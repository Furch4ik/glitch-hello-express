const express = require('express');
const { createServer } = require('http');
const { WebSocketServer } = require('ws');

const app = express();
const server = createServer(app);
const wss = new WebSocketServer({ server });

app.use(express.static('public'));

// rooms: roomId -> { host: ws, viewers: Set<ws> }
const rooms = new Map();

function send(ws, data) {
  if (ws && ws.readyState === 1) ws.send(JSON.stringify(data));
}

wss.on('connection', ws => {
  ws.info = {};

  ws.on('message', raw => {
    let msg;
    try { msg = JSON.parse(raw); } catch { return; }

    const { type, room, role, offer, answer, candidate } = msg;

    if (type === 'join') {
      ws.info = { room, role };
      if (!rooms.has(room)) rooms.set(room, { host: null, viewers: new Set() });
      const r = rooms.get(room);

      if (role === 'host') {
        r.host = ws;
        // Tell all waiting viewers host is here
        r.viewers.forEach(v => send(v, { type: 'host-ready' }));
        send(ws, { type: 'joined', role: 'host', viewers: r.viewers.size });
      } else {
        r.viewers.add(ws);
        if (r.host) {
          // Tell host new viewer joined
          send(r.host, { type: 'viewer-joined' });
          send(ws, { type: 'host-ready' });
        } else {
          send(ws, { type: 'waiting' });
        }
      }
    }

    else if (type === 'offer') {
      const r = rooms.get(ws.info.room);
      if (r) r.viewers.forEach(v => send(v, { type: 'offer', offer }));
    }

    else if (type === 'answer') {
      const r = rooms.get(ws.info.room);
      if (r && r.host) send(r.host, { type: 'answer', answer });
    }

    else if (type === 'ice') {
      const r = rooms.get(ws.info.room);
      if (!r) return;
      if (ws.info.role === 'host') {
        r.viewers.forEach(v => send(v, { type: 'ice', candidate }));
      } else {
        if (r.host) send(r.host, { type: 'ice', candidate });
      }
    }
  });

  ws.on('close', () => {
    const { room, role } = ws.info;
    if (!room) return;
    const r = rooms.get(room);
    if (!r) return;
    if (role === 'host') {
      r.host = null;
      r.viewers.forEach(v => send(v, { type: 'host-left' }));
    } else {
      r.viewers.delete(ws);
    }
  });
});

const PORT = process.env.PORT || 3000;
server.listen(PORT, () => console.log('Signaling server on', PORT));
