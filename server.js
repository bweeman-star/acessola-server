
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
    version: '0.5'
  }));
});

const wss = new WebSocketServer({
  server,
  maxPayload: 16384
});

const devices = new Map();
const requests = new Map();

function send(ws, data) {
  if (ws && ws.readyState === 1) {
    ws.send(JSON.stringify(data));
  }
}

function error(ws, message) {
  send(ws, { type: 'error', message });
}

wss.on('connection', ws => {
  if (wss.clients.size > 1000) {
    ws.close(1013);
    return;
  }

  ws.alive = true;
  ws.deviceId = null;
  ws.lastRequest = 0;

  send(ws, {
    type: 'welcome',
    sessionId: randomUUID()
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
        const id = String(msg.deviceId || '');

        if (!/^\d{9}$/.test(id)) {
          return error(ws, 'Invalid device ID');
        }

        if (ws.deviceId && ws.deviceId !== id) {
          return error(ws, 'Already registered');
        }

        if (devices.has(id) && devices.get(id) !== ws) {
          return error(ws, 'Device ID already connected');
        }

        ws.deviceId = id;
        devices.set(id, ws);

        send(ws, {
          type: 'registered',
          deviceId: id
        });

        return;
      }

      if (!ws.deviceId) {
        return error(ws, 'Device not registered');
      }

      if (msg.type === 'access_request') {
        const targetId = String(msg.targetId || '');

        if (Date.now() - ws.lastRequest < 10000) {
          return error(ws, 'Aguarde antes de tentar novamente');
        }

        ws.lastRequest = Date.now();

        if (!/^\d{9}$/.test(targetId)) {
          return error(ws, 'ID invalido');
        }

        if (targetId === ws.deviceId) {
          return error(ws, 'Voce nao pode conectar ao proprio ID');
        }

        const target = devices.get(targetId);

        if (!target || target.readyState !== 1) {
          return error(ws, 'Dispositivo offline');
        }

        for (const req of requests.values()) {
          if (req.from === ws || req.to === target) {
            return error(ws, 'Existe uma solicitacao pendente');
          }
        }

        const requestId = randomUUID();

        requests.set(requestId, {
          from: ws,
          to: target,
          expires: Date.now() + 60000
        });

        send(target, {
          type: 'incoming_request',
          requestId,
          fromId: ws.deviceId
        });

        send(ws, {
          type: 'request_sent',
          requestId,
          targetId
        });

        return;
      }

      if (msg.type === 'access_response') {
        const requestId = String(msg.requestId || '');
        const req = requests.get(requestId);

        if (!req || req.to !== ws || req.expires <= Date.now()) {
          return error(ws, 'Solicitacao invalida ou expirada');
        }

        if (typeof msg.accepted !== 'boolean') {
          return error(ws, 'Resposta invalida');
        }

        requests.delete(requestId);

        send(req.from, {
          type: 'access_result',
          requestId,
          accepted: msg.accepted,
          targetId: ws.deviceId
        });

        send(ws, {
          type: 'response_confirmed',
          requestId,
          accepted: msg.accepted
        });

        return;
      }

      error(ws, 'Unsupported message');

    } catch {
      error(ws, 'Invalid message');
    }
  });

  ws.on('close', () => {
    if (devices.get(ws.deviceId) === ws) {
      devices.delete(ws.deviceId);
    }

    for (const [id, req] of requests) {
      if (req.from === ws || req.to === ws) {
        const other = req.from === ws ? req.to : req.from;

        send(other, {
          type: 'request_cancelled',
          requestId: id
        });

        requests.delete(id);
      }
    }
  });
});

setInterval(() => {
  for (const ws of wss.clients) {
    if (!ws.alive) {
      ws.terminate();
      continue;
    }

    ws.alive = false;
    ws.ping();
  }
}, 30000).unref();

setInterval(() => {
  for (const [id, req] of requests) {
    if (req.expires <= Date.now()) {
      send(req.from, {
        type: 'request_expired',
        requestId: id
      });

      send(req.to, {
        type: 'request_expired',
        requestId: id
      });

      requests.delete(id);
    }
  }
}, 1000).unref();

server.listen(process.env.PORT || 3000, '0.0.0.0');
