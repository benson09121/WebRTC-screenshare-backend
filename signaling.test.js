const { spawn } = require('node:child_process');
const http = require('node:http');
const path = require('node:path');
const WebSocket = require('ws');

const PORT = 19080 + (process.pid % 500);
const URL = `ws://127.0.0.1:${PORT}`;

const waitForServer = (child) =>
  new Promise((resolve, reject) => {
    const timer = setTimeout(
      () => reject(new Error('Signaling server did not start')),
      5000,
    );
    child.stdout.on('data', (chunk) => {
      if (chunk.toString().includes('Signaling server running')) {
        clearTimeout(timer);
        resolve();
      }
    });
    child.once('exit', (code) =>
      reject(new Error(`Signaling server exited with ${code}`)),
    );
  });

const connect = (targetUrl = URL) =>
  new Promise((resolve, reject) => {
    const ws = new WebSocket(targetUrl);
    ws.once('open', () => resolve(ws));
    ws.once('error', reject);
  });

const waitForType = (ws, type) =>
  new Promise((resolve, reject) => {
    const timer = setTimeout(() => {
      ws.off('message', onMessage);
      reject(new Error(`Timed out waiting for ${type}`));
    }, 3000);

    const onMessage = (raw) => {
      const message = JSON.parse(raw.toString());
      if (message.type !== type) return;
      clearTimeout(timer);
      ws.off('message', onMessage);
      resolve(message);
    };
    ws.on('message', onMessage);
  });

const expectNoType = (ws, type, duration = 150) =>
  new Promise((resolve, reject) => {
    const onMessage = (raw) => {
      const message = JSON.parse(raw.toString());
      if (message.type !== type) return;
      clearTimeout(timer);
      ws.off('message', onMessage);
      reject(new Error(`Unexpected ${type}`));
    };
    const timer = setTimeout(() => {
      ws.off('message', onMessage);
      resolve();
    }, duration);
    ws.on('message', onMessage);
  });

const join = async (ws, clientId) => {
  const joined = waitForType(ws, 'room-joined');
  ws.send(JSON.stringify({ type: 'join-room', roomId: 'T3ST1', clientId }));
  return joined;
};

test('enforces room capacity and supports presence across reconnects', async () => {
  const server = spawn(process.execPath, [path.join(__dirname, 'server.js')], {
    env: {
      ...process.env,
      PORT: String(PORT),
      PEER_RECONNECT_GRACE_MS: '250',
      CLOUDFLARE_TURN_KEY_ID: '',
      CLOUDFLARE_TURN_API_TOKEN: '',
    },
    stdio: ['ignore', 'pipe', 'pipe'],
  });
  afterAll(() => server.kill());
  await waitForServer(server);

  const iceRes = await fetch(`http://127.0.0.1:${PORT}/ice-servers`);
  expect(iceRes.status).toBe(200);
  const iceJson = await iceRes.json();
  expect(iceJson.iceServers).toEqual([
    {
      urls: ['stun:stun.l.google.com:19302', 'stun:stun1.l.google.com:19302'],
    },
  ]);

  const first = await connect();
  const second = await connect();
  const third = await connect();
  afterAll(() => {
    first.close();
    second.close();
    third.close();
  });

  const firstJoined = await join(first, 'client-first');
  expect(firstJoined.participantCount).toBe(1);
  expect(firstJoined.peerClientId).toBeNull();

  const firstSawPeer = waitForType(first, 'peer-joined');
  const secondJoined = await join(second, 'client-second');
  expect(secondJoined.participantCount).toBe(2);
  expect(secondJoined.peerClientId).toBe('client-first');
  const peerJoinedMsg = await firstSawPeer;
  expect(peerJoinedMsg.peerClientId).toBe('client-second');

  const healthRes = await fetch(`http://127.0.0.1:${PORT}/health`);
  expect(healthRes.status).toBe(200);
  const healthJson = await healthRes.json();
  expect(healthJson.ok).toBe(true);
  expect(healthJson.rooms).toBe(1);

  const pongPromise = waitForType(first, 'pong');
  first.send(JSON.stringify({ type: 'ping', ts: 12345 }));
  const pongMsg = await pongPromise;
  expect(pongMsg.ts).toBe(12345);
  await expectNoType(second, 'pong');
  await expectNoType(second, 'ping');

  const roomFull = waitForType(third, 'room-full');
  third.send(
    JSON.stringify({
      type: 'join-room',
      roomId: 'T3ST1',
      clientId: 'client-third',
    }),
  );
  await roomFull;

  const replacement = await connect();
  afterAll(() => replacement.close());
  const firstSawReconnecting = waitForType(first, 'peer-reconnecting');
  second.close();
  await firstSawReconnecting;

  const firstSawReconnect = waitForType(first, 'peer-reconnected');
  const replacementJoined = await join(replacement, 'client-second');
  expect(replacementJoined.participantCount).toBe(2);
  expect(replacementJoined.peerClientId).toBe('client-first');
  const reconnectedMsg = await firstSawReconnect;
  expect(reconnectedMsg.peerClientId).toBe('client-second');
  await expectNoType(first, 'peer-left');

  const peerLeft = waitForType(first, 'peer-left');
  replacement.send(JSON.stringify({ type: 'leave-room' }));
  const leftMsg = await peerLeft;
  expect(leftMsg.explicit).toBe(true);
  expect(leftMsg.peerClientId).toBe('client-second');
});

test('mints and caches Cloudflare TURN credentials over HTTP and WebSocket', async () => {
  let mockHits = 0;
  let capturedAuth = null;
  let capturedBody = null;
  let capturedPath = null;
  const mockIceServers = [
    {
      urls: [
        'stun:stun.cloudflare.com:3478',
        'turn:turn.cloudflare.com:3478?transport=udp',
        'turn:turn.cloudflare.com:3478?transport=tcp',
        'turns:turn.cloudflare.com:5349?transport=tcp',
      ],
      username: 'xxxx',
      credential: 'yyyy',
    },
  ];

  const mockCloudflare = http.createServer((req, res) => {
    mockHits += 1;
    capturedAuth = req.headers.authorization;
    capturedPath = req.url;
    let rawBody = '';
    req.on('data', (chunk) => {
      rawBody += chunk;
    });
    req.on('end', () => {
      capturedBody = JSON.parse(rawBody);
      res.writeHead(200, { 'Content-Type': 'application/json' });
      res.end(JSON.stringify({ iceServers: mockIceServers }));
    });
  });

  await new Promise((resolve) =>
    mockCloudflare.listen(0, '127.0.0.1', resolve),
  );
  const mockPort = mockCloudflare.address().port;
  const turnPort = PORT + 501;
  const server = spawn(process.execPath, [path.join(__dirname, 'server.js')], {
    env: {
      ...process.env,
      PORT: String(turnPort),
      CLOUDFLARE_TURN_KEY_ID: 'test-turn-key-id',
      CLOUDFLARE_TURN_API_TOKEN: 'test-api-token',
      CLOUDFLARE_TURN_TTL_SECONDS: '86400',
      CLOUDFLARE_TURN_API_BASE_URL: `http://127.0.0.1:${mockPort}`,
    },
    stdio: ['ignore', 'pipe', 'pipe'],
  });

  let clientA = null;
  let clientB = null;
  try {
    await waitForServer(server);

    const firstHttpRes = await fetch(
      `http://127.0.0.1:${turnPort}/ice-servers`,
    );
    expect(firstHttpRes.status).toBe(200);
    expect(firstHttpRes.headers.get('cache-control')).toContain('no-store');
    const firstHttpJson = await firstHttpRes.json();
    expect(firstHttpJson).toEqual({ iceServers: mockIceServers });
    expect(capturedPath).toBe(
      '/v1/turn/keys/test-turn-key-id/credentials/generate-ice-servers',
    );
    expect(capturedAuth).toBe('Bearer test-api-token');
    expect(capturedBody).toEqual({ ttl: 86400 });
    expect(mockHits).toBe(1);

    const secondHttpRes = await fetch(
      `http://127.0.0.1:${turnPort}/ice-servers`,
    );
    expect(secondHttpRes.status).toBe(200);
    expect(await secondHttpRes.json()).toEqual({ iceServers: mockIceServers });
    expect(mockHits).toBe(1);

    clientA = await connect(`ws://127.0.0.1:${turnPort}`);
    clientB = await connect(`ws://127.0.0.1:${turnPort}`);
    await join(clientA, 'ws-a');
    const sawPeer = waitForType(clientA, 'peer-joined');
    await join(clientB, 'ws-b');
    await sawPeer;

    const wsIcePromise = waitForType(clientA, 'ice-servers');
    clientA.send(JSON.stringify({ type: 'get-ice-servers' }));
    const wsIceMsg = await wsIcePromise;
    expect(wsIceMsg.iceServers).toEqual(mockIceServers);
    await expectNoType(clientB, 'ice-servers');
  } finally {
    clientA?.close();
    clientB?.close();
    server.kill();
    await new Promise((resolve) => mockCloudflare.close(resolve));
  }
});
