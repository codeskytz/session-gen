import express from 'express'
import cors from 'cors'
import path from 'path'
import { fileURLToPath } from 'url'
import fs from 'fs'
import fsPromises from 'fs/promises'
import { randomUUID } from 'crypto'
import Pino from 'pino'
import QRCode from 'qrcode'
import { makeWASocket, useMultiFileAuthState, DisconnectReason } from '@whiskeysockets/baileys'

const logger = Pino({ level: 'info' })
const __filename = fileURLToPath(import.meta.url)
const __dirname = path.dirname(__filename)

const app = express()
app.use(cors())
app.use(express.json())
app.use(express.static(path.join(__dirname, 'public')))

const PORT = process.env.PORT || 3000

// In-memory sessions state for SSE and management
const sessions = new Map()

function sendSSE(res, event, data) {
  res.write(`event: ${event}\n`)
  res.write(`data: ${JSON.stringify(data)}\n\n`)
}

// Utility: read auth dir and serialize files as base64 object
async function serializeAuthDir(dir) {
  const out = {}
  try {
    const files = await fsPromises.readdir(dir)
    for (const f of files) {
      const fp = path.join(dir, f)
      const stat = await fsPromises.stat(fp)
      if (stat.isFile()) {
        const buf = await fsPromises.readFile(fp)
        out[f] = buf.toString('base64')
      }
    }
  } catch (e) {
    logger.warn({err:e}, 'serializeAuthDir failed')
  }
  return out
}

async function cleanupDir(dir) {
  try {
    await fsPromises.rm(dir, { recursive: true, force: true })
  } catch (e) {
    logger.warn({err:e}, 'cleanup failed')
  }
}

// SSE endpoint for clients to listen for session updates
app.get('/events/:id', (req, res) => {
  const { id } = req.params
  res.setHeader('Content-Type', 'text/event-stream')
  res.setHeader('Cache-Control', 'no-cache')
  res.setHeader('Connection', 'keep-alive')
  res.flushHeaders()

  sessions.set(id, { sse: res })

  // send initial
  sendSSE(res, 'status', { status: 'waiting' })

  req.on('close', () => {
    sessions.delete(id)
    try { res.end() } catch(e){}
  })
})

app.get('/', (req, res) => {
  res.sendFile(path.join(__dirname, 'public', 'index.html'))
})

// POST /qr - start a QR login flow
app.post('/qr', async (req, res) => {
  const sessionId = randomUUID()
  const authDir = path.join(__dirname, 'auth', sessionId)
  await fsPromises.mkdir(authDir, { recursive: true })

  let socket
  try {
    const { state, saveCreds } = await useMultiFileAuthState(authDir)

    socket = makeWASocket({
      auth: state,
      printQRInTerminal: false,
      // emulate desktop for more history if needed
    })

    socket.ev.on('creds.update', saveCreds)

    // Listen to connection.update for QR and status
    socket.ev.on('connection.update', async (update) => {
      const { connection, lastDisconnect, qr } = update

      const sess = sessions.get(sessionId)

      if (qr) {
        const dataUrl = await QRCode.toDataURL(qr)
        // Send immediate response with QR data
        res.json({ sessionId, qr: dataUrl })
        // send SSE if client connected
        if (sess && sess.sse) sendSSE(sess.sse, 'qr', { qr: dataUrl })
      }

      if (connection === 'open') {
        logger.info('connection opened')
        if (sess && sess.sse) sendSSE(sess.sse, 'status', { status: 'connected' })

        // create token from auth dir
        const filesObj = await serializeAuthDir(authDir)
        const payload = JSON.stringify({ files: filesObj })
        const token = 'CODESKYTZ-MD_' + Buffer.from(payload).toString('base64')

        // try to send token to the authenticated user's jid
        const jid = state.creds?.me?.id || null
        if (jid) {
          try {
            await socket.sendMessage(jid, { text: token })
            if (sess && sess.sse) sendSSE(sess.sse, 'status', { status: 'token_sent' })
          } catch (e) {
            logger.warn({err:e}, 'failed to send token via WA')
            if (sess && sess.sse) sendSSE(sess.sse, 'status', { status: 'token_failed', error: e?.message })
          }
        } else {
          if (sess && sess.sse) sendSSE(sess.sse, 'status', { status: 'no_jid' })
        }

        // cleanup: close socket and delete auth dir
        try {
          await socket.logout()
        } catch (e) {}
        try { socket.ws.close() } catch (e) {}
        await cleanupDir(authDir)
        if (sess && sess.sse) {
          sendSSE(sess.sse, 'finished', { status: 'done' })
          try { sess.sse.end() } catch(e){}
        }
      }

      if (connection === 'close') {
        const shouldReconnect = (lastDisconnect?.error)?.output?.statusCode !== DisconnectReason.loggedOut
        logger.info({shouldReconnect}, 'connection closed')
      }
    })

  } catch (err) {
    logger.error({err}, 'QR flow failed')
    try { res.status(500).json({ error: 'failed to start qr session' }) } catch(e){}
    await cleanupDir(authDir)
    try { if (socket) { await socket.logout(); socket.ws.close() } } catch(e){}
  }
})

// POST /pair - pairing code flow
app.post('/pair', async (req, res) => {
  const { phoneNumber } = req.body || {}
  if (!phoneNumber) return res.status(400).json({ error: 'phoneNumber required in E.164 without plus' })

  const sessionId = randomUUID()
  const authDir = path.join(__dirname, 'auth', sessionId)
  await fsPromises.mkdir(authDir, { recursive: true })

  let socket
  try {
    const { state, saveCreds } = await useMultiFileAuthState(authDir)

    socket = makeWASocket({ auth: state, printQRInTerminal: false })
    socket.ev.on('creds.update', saveCreds)

    // request pairing code once connecting or qr event happens
    socket.ev.on('connection.update', async (update) => {
      const { connection, lastDisconnect, qr } = update
      const sess = sessions.get(sessionId)

      if (connection === 'connecting' || qr) {
        try {
          const code = await socket.requestPairingCode(phoneNumber)
          // send code back immediately
          res.json({ sessionId, pairingCode: code })
          if (sess && sess.sse) sendSSE(sess.sse, 'pair', { pairingCode: code })
        } catch (e) {
          logger.warn({err:e}, 'requestPairingCode failed')
          try { res.status(500).json({ error: 'failed request pairing code' }) } catch(e){}
        }
      }

      if (connection === 'open') {
        if (sess && sess.sse) sendSSE(sess.sse, 'status', { status: 'connected' })

        const filesObj = await serializeAuthDir(authDir)
        const payload = JSON.stringify({ files: filesObj })
        const token = 'CODESKYTZ-MD_' + Buffer.from(payload).toString('base64')

        // send token to provided phone number
        const jid = `${phoneNumber}@s.whatsapp.net`
        try {
          await socket.sendMessage(jid, { text: token })
          if (sess && sess.sse) sendSSE(sess.sse, 'status', { status: 'token_sent' })
        } catch (e) {
          logger.warn({err:e}, 'failed to send token via WA')
          if (sess && sess.sse) sendSSE(sess.sse, 'status', { status: 'token_failed', error: e?.message })
        }

        try { await socket.logout() } catch (e) {}
        try { socket.ws.close() } catch (e) {}
        await cleanupDir(authDir)
        if (sess && sess.sse) {
          sendSSE(sess.sse, 'finished', { status: 'done' })
          try { sess.sse.end() } catch(e){}
        }
      }

      if (connection === 'close') {
        const shouldReconnect = (lastDisconnect?.error)?.output?.statusCode !== DisconnectReason.loggedOut
        logger.info({shouldReconnect}, 'connection closed')
      }
    })

  } catch (err) {
    logger.error({err}, 'Pair flow failed')
    try { res.status(500).json({ error: 'failed to start pairing session' }) } catch(e){}
    await cleanupDir(authDir)
    try { if (socket) { await socket.logout(); socket.ws.close() } } catch(e){}
  }
})

app.listen(PORT, () => logger.info(`CODESKYTZ-MD server running on http://localhost:${PORT}`))
