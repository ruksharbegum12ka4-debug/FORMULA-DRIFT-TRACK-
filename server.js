// Formula Drift multiplayer server: rooms + live player state over WebSocket.
// Run: npm install && npm start   (serves the game at http://localhost:3000 too)
const http = require('http');
const fs = require('fs');
const path = require('path');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 3000;
const MAX_PLAYERS = 8;
const rooms = new Map(); // roomName -> Map(playerId -> { ws, presence })
let counter = 1;

const server = http.createServer((req, res) => {
  if (req.url === '/health') { res.writeHead(200); res.end('ok'); return; }
  fs.readFile(path.join(__dirname, 'public', 'index.html'), (err, data) => {
    if (err) { res.writeHead(404); res.end('Not found'); return; }
    res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8' });
    res.end(data);
  });
});

const wss = new WebSocketServer({ server, maxPayload: 4096 });

function clean(d) {
  const o = {};
  for (const k of ['name', 'c', 'map', 'x', 'y', 'h', 'pr', 'fin', 'go', 'np']) {
    if (!(k in d)) continue;
    const v = d[k];
    if (k === 'name' || k === 'c' || k === 'map') { if (typeof v === 'string') o[k] = v.slice(0, 16); }
    else if (v === null) o[k] = null;
    else if (typeof v === 'number' && isFinite(v)) o[k] = v;
  }
  return o;
}
const send = (ws, m) => { if (ws.readyState === 1) ws.send(JSON.stringify(m)); };
function broadcastPeers(room) {
  const d = {};
  for (const [id, p] of room) d[id] = p.presence;
  for (const [, p] of room) send(p.ws, { t: 'peers', d });
}

wss.on('connection', (ws) => {
  const id = 'p' + (counter++).toString(36) + Math.random().toString(36).slice(2, 5);
  let room = null, roomName = null;
  ws.isAlive = true;
  ws.on('pong', () => { ws.isAlive = true; });

  ws.on('message', (raw) => {
    let m; try { m = JSON.parse(raw); } catch (e) { return; }
    if (m.t === 'join' && !room) {
      roomName = String(m.room || 'lobby').slice(0, 24).replace(/[^a-zA-Z0-9-]/g, '') || 'lobby';
      if (!rooms.has(roomName)) rooms.set(roomName, new Map());
      const r = rooms.get(roomName);
      if (r.size >= MAX_PLAYERS) { send(ws, { t: 'full' }); ws.close(); return; }
      room = r;
      room.set(id, { ws, presence: {} });
      send(ws, { t: 'welcome', id });
      broadcastPeers(room);
    } else if (m.t === 'p' && room && m.d && typeof m.d === 'object') {
      const d = clean(m.d);
      Object.assign(room.get(id).presence, d);
      for (const [oid, o] of room) if (oid !== id) send(o.ws, { t: 'u', id, d });
    }
  });

  ws.on('close', () => {
    if (!room) return;
    room.delete(id);
    if (room.size === 0) rooms.delete(roomName);
    else for (const [, o] of room) send(o.ws, { t: 'left', id });
  });
});

// drop dead connections
setInterval(() => {
  for (const ws of wss.clients) {
    if (!ws.isAlive) { ws.terminate(); continue; }
    ws.isAlive = false; ws.ping();
  }
}, 30000);

server.listen(PORT, () => console.log('Formula Drift server on port ' + PORT));
