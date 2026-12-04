const path = require('node:path');
const express = require('express');
const http = require('http');
const WebSocket = require('ws');
const cors = require('cors');
const {
  DEFAULT_STUN_ICE_SERVERS,
  loadLocalEnvFile,
  createTurnCredentialService,
} = require('./turnCredentials');

loadLocalEnvFile(path.join(__dirname, '.env'));
const turnCredentialService = createTurnCredentialService();

const app = express();
const configuredOrigins = (
  process.env.CORS_ALLOWLIST ||
  process.env.CORS_ORIGINS ||
  'http://localhost:5173,http://127.0.0.1:5173'
)
  .split(',')
  .map((origin) => origin.trim())
  .filter(Boolean);
app.use(
  cors({
    origin(origin, callback) {
      // Non-browser clients and same-origin requests do not send Origin.
      if (!origin || configuredOrigins.includes(origin))
        return callback(null, true);
      return callback(null, false);
    },
    methods: ['GET', 'HEAD', 'OPTIONS'],
    allowedHeaders: ['Content-Type', 'Authorization'],
    credentials: false,
  }),
);
app.disable('x-powered-by');
app.use((req, res, next) => {
  res.setHeader('X-Content-Type-Options', 'nosniff');
  res.setHeader('X-Frame-Options', 'DENY');
  res.setHeader('Referrer-Policy', 'no-referrer');
  res.setHeader(
    'Permissions-Policy',
    'camera=(self), microphone=(self), geolocation=()',
  );
  res.setHeader(
    'Content-Security-Policy',
    "default-src 'none'; frame-ancestors 'none'",
  );
  if (req.secure || req.headers['x-forwarded-proto'] === 'https')
    res.setHeader(
      'Strict-Transport-Security',
      'max-age=31536000; includeSubDomains',
    );
  next();
});
const server = http.createServer(app);
app.get('/health', (req, res) => {
  void req;
  res
    .status(200)
    .json({ ok: true, rooms: rooms.size, clients: wss.clients.size });
});
app.get('/ice-servers', async (req, res) => {
  void req;
  res.setHeader('Cache-Control', 'no-store');
  const result = await turnCredentialService.getIceServers();
  res.status(200).json({ iceServers: result.iceServers });
});
const wss = new WebSocket.Server({ server });
const SIGNALING_HEARTBEAT_MS =
  Number(process.env.SIGNALING_HEARTBEAT_MS) || 25000;

// Ephemeral signaling for two-person P2P rooms. Nothing is persisted.
const rooms = new Map();
const ROOM_ID_PATTERN = /^[A-Z0-9]{3,8}$/;
const PEER_RECONNECT_GRACE_MS =
  Number(process.env.PEER_RECONNECT_GRACE_MS) || 30000;

const send = (ws, data) => {
  if (ws.readyState === WebSocket.OPEN) ws.send(JSON.stringify(data));
};

const leaveRoom = (ws, notifyPeer = true, explicit = false) => {
  if (!ws.roomId) return;

  if (ws.disconnectTimer) {
    clearTimeout(ws.disconnectTimer);
    ws.disconnectTimer = null;
  }

  const roomId = ws.roomId;
  const leavingClientId = ws.clientId || null;
  const room = rooms.get(roomId);
  ws.roomId = null;
  if (!room) return;

  room.delete(ws);
  console.log(`Client left room ${roomId}. Total in room: ${room.size}`);

  if (notifyPeer) {
    for (const client of room)
      send(client, {
        type: 'peer-left',
        peerClientId: leavingClientId,
        explicit,
      });
  }

  if (room.size === 0) rooms.delete(roomId);
};

wss.on('connection', (ws) => {
  ws.roomId = null;
  ws.clientId = null;
  ws.disconnectTimer = null;
  ws.isAlive = true;
  ws.on('pong', () => {
    ws.isAlive = true;
  });

  ws.on('message', (message) => {
    let data;
    try {
      data = JSON.parse(message);
    } catch {
      return;
    }

    if (data.type === 'ping') {
      ws.isAlive = true;
      send(ws, {
        type: 'pong',
        ts: typeof data.ts === 'number' ? data.ts : Date.now(),
      });
      return;
    }

    if (data.type === 'leave-room') {
      leaveRoom(ws, true, true);
      return;
    }

    if (data.type === 'get-ice-servers') {
      turnCredentialService
        .getIceServers()
        .then((result) => {
          send(ws, { type: 'ice-servers', iceServers: result.iceServers });
        })
        .catch(() => {
          send(ws, {
            type: 'ice-servers',
            iceServers: DEFAULT_STUN_ICE_SERVERS,
          });
        });
      return;
    }

    if (data.type === 'join-room') {
      const roomId =
        typeof data.roomId === 'string' ? data.roomId.trim().toUpperCase() : '';
      const clientId = typeof data.clientId === 'string' ? data.clientId : '';
      if (!ROOM_ID_PATTERN.test(roomId) || !clientId) {
        send(ws, { type: 'room-error', message: 'Invalid room code.' });
        return;
      }

      if (ws.roomId && ws.roomId !== roomId) leaveRoom(ws);

      const room = rooms.get(roomId) || new Set();

      // A reconnect from the same browser takes over its reserved room seat.
      let replacedDisconnectedClient = false;
      for (const existingClient of room) {
        if (existingClient !== ws && existingClient.clientId === clientId) {
          replacedDisconnectedClient = Boolean(existingClient.disconnectTimer);
          if (existingClient.disconnectTimer) {
            clearTimeout(existingClient.disconnectTimer);
            existingClient.disconnectTimer = null;
          }
          room.delete(existingClient);
          existingClient.roomId = null;
          existingClient.close(4001, 'Replaced by reconnect');
        }
      }

      if (!room.has(ws) && room.size >= 2) {
        send(ws, { type: 'room-full' });
        return;
      }

      ws.roomId = roomId;
      ws.clientId = clientId;
      room.add(ws);
      rooms.set(roomId, room);

      const existingPeer = [...room].find((client) => client !== ws) || null;
      console.log(`Client joined room ${roomId}. Total in room: ${room.size}`);
      send(ws, {
        type: 'room-joined',
        participantCount: room.size,
        peerClientId: existingPeer?.clientId || null,
      });

      // A quick signaling reconnect should not tear down healthy peer media. If the
      // media path also failed, the existing peer will start a fresh negotiation.
      if (room.size === 2) {
        for (const client of room) {
          if (client !== ws) {
            send(client, {
              type: replacedDisconnectedClient
                ? 'peer-reconnected'
                : 'peer-joined',
              peerClientId: ws.clientId,
            });
          }
        }
      }

      return;
    }

    // Broadcast signaling message to all OTHER clients in the same room
    const room = ws.roomId ? rooms.get(ws.roomId) : null;
    if (room) {
      for (const client of room) {
        if (client !== ws && client.readyState === WebSocket.OPEN) {
          // Send raw message string forward
          client.send(message.toString());
        }
      }
    }
  });

  ws.on('close', () => {
    if (!ws.roomId || ws.disconnectTimer) return;

    const room = rooms.get(ws.roomId);
    if (!room?.has(ws)) return;

    for (const client of room) {
      if (client !== ws) send(client, { type: 'peer-reconnecting' });
    }

    // WebSocket loss does not necessarily mean the WebRTC media path was lost.
    // Hold the ephemeral seat briefly so a reconnect can preserve a healthy call.
    ws.disconnectTimer = setTimeout(() => {
      ws.disconnectTimer = null;
      leaveRoom(ws);
    }, PEER_RECONNECT_GRACE_MS);
  });
});

// Keep idle signaling sockets alive through common proxy timeouts and detect
// half-open connections so the client can reconnect instead of hanging forever.
const heartbeat = setInterval(() => {
  for (const ws of wss.clients) {
    if (!ws.isAlive) {
      ws.terminate();
      continue;
    }
    ws.isAlive = false;
    ws.ping();
  }
}, SIGNALING_HEARTBEAT_MS);

wss.on('close', () => clearInterval(heartbeat));

const PORT = process.env.PORT || 9080;
if (require.main === module) {
  server.listen(PORT, () => {
    console.log(`Signaling server running on port ${PORT}`);
  });
}

module.exports = { app, server, wss, rooms };
