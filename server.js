const http = require('node:http');
const { WebSocketServer } = require('ws');
const { randomUUID } = require('node:crypto');

const server = http.createServer((req, res) => {
  const valid = req.url === '/' || req.url === '/health';

  res.writeHead(valid ? 200 : 404, {
    'Content-Type': 'application/json'
  });

  res.end(JSON.stringify({
    service: 'Acessola',
    status: 'online',
    version: '0.4'
  }));
});

const wss = new WebSocketServer({
  server,
  maxPayload: 16384
});

const devices = new Map();
const registeredDevices = new Map();

function send(ws, data) {
  if (ws.readyState === 1) {
    ws.send(JSON.stringify(data));
  }
}

wss.on('connection', ws => {
  if (devices.size >= 1000) {
    ws.close(1013);
    return;
  }

  const id = randomUUID();

  devices.set(id, ws);
  ws.alive = true;
  ws.deviceId = null;

  send(ws, {
    type: 'welcome',
    sessionId: id
  });

  ws.on('pong', () => {
    ws.alive = true;
  });

  ws.on('error', () => {});

  ws.on('message', raw => {
    try {
      const msg = JSON.parse(raw.toString());

      if (msg.type === 'ping') {
        send(ws, { type: 'pong' });
        return;
      }

      if (msg.type === 'register') {
        const deviceId = String(msg.deviceId || '');

        if (!/^\d{9}$/.test(deviceId)) {
          send(ws, {
            type: 'error',
            message: 'Invalid device ID'
          });
          return;
        }

        if (ws.deviceId && ws.deviceId !== deviceId) {
          send(ws, {
            type: 'error',
            message: 'Already registered'
          });
          return;
        }

        const existing = registeredDevices.get(deviceId);

        if (existing && existing !== ws) {
          send(ws, {
            type: 'error',
            message: 'Device ID already connected'
          });
          return;
        }

        ws.deviceId = deviceId;
        registeredDevices.set(deviceId, ws);

        send(ws, {
          type: 'registered',
          deviceId
        });

        return;
      }

      send(ws, {
        type: 'error',
        message: 'Unsupported message'
      });

    } catch {
      send(ws, {
        type: 'error',
        message: 'Invalid JSON'
      });
    }
  });

  ws.on('close', () => {
    devices.delete(id);

    if (registeredDevices.get(ws.deviceId) === ws) {
      registeredDevices.delete(ws.deviceId);
    }
  });
});

setInterval(() => {
  for (const ws of devices.values()) {
    if (!ws.alive) {
      ws.terminate();
      continue;
    }

    ws.alive = false;
    ws.ping();
  }
}, 30000).unref();

server.listen(process.env.PORT || 3000, '0.0.0.0');
