// Tiny room server: serves index.html and relays presence + messages between the players of a named room.
// Run:  npm install   then   node server.js     (default port 3000, change with PORT=4000 node server.js)
const http = require('http');
const fs = require('fs');
const path = require('path');
const { WebSocketServer } = require('ws');

const PORT = Number(process.env.PORT) || 3000;
const INDEX = path.join(__dirname, 'index.html');
const NAME_RE = /^[A-Za-z0-9_-]{1,32}$/;
const MAX_CHANNELS_PER_CONN = 4;
const MAX_PRESENCE_BYTES = 2048;
const MAX_EMIT_BYTES = 16 * 1024;

const server = http.createServer((req, res) => {
  const url = (req.url || '/').split('?')[0];
  if (url === '/' || url === '/index.html') {
    fs.readFile(INDEX, (err, buf) => {
      if (err) { res.writeHead(500); res.end('index.html not found next to server.js'); return; }
      res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8', 'Cache-Control': 'no-store' });
      res.end(buf);
    });
  } else { res.writeHead(404); res.end('Not found'); }
});

const wss = new WebSocketServer({ server, maxPayload: 64 * 1024 });
const channels = new Map();   // channel name -> Map(peerId -> { ws, by, presence, upd })
let counter = 0;

const send = (ws, obj) => { if (ws.readyState === 1) ws.send(JSON.stringify(obj)); };
function others(name, except, obj) {
  const ch = channels.get(name); if (!ch) return;
  const s = JSON.stringify(obj);
  ch.forEach((m, id) => { if (id !== except && m.ws.readyState === 1) m.ws.send(s); });
}
function leave(ws, name) {
  if (!ws.joined.has(name)) return;
  ws.joined.delete(name);
  const ch = channels.get(name); if (!ch) return;
  ch.delete(ws.id);
  others(name, ws.id, { t: 'gone', ch: name, peer: ws.id });
  if (!ch.size) channels.delete(name);
}

wss.on('connection', (ws) => {
  ws.id = 'p' + (++counter).toString(36) + Math.random().toString(36).slice(2, 6);
  ws.joined = new Set();
  ws.alive = true;
  ws.tokens = 600; ws.tokenAt = Date.now();
  ws.on('pong', () => { ws.alive = true; });
  send(ws, { t: 'hello', id: ws.id });

  ws.on('message', (raw) => {
    const now = Date.now();   // simple flood guard: ~300 messages per second, bursts up to 600
    ws.tokens = Math.min(600, ws.tokens + (now - ws.tokenAt) * 0.3); ws.tokenAt = now;
    if (ws.tokens < 1) return;
    ws.tokens -= 1;
    let m; try { m = JSON.parse(raw.toString()); } catch (e) { return; }
    if (!m || typeof m.t !== 'string' || typeof m.ch !== 'string' || !NAME_RE.test(m.ch)) return;
    const name = m.ch;

    if (m.t === 'join') {
      if (!ws.joined.has(name)) {
        if (ws.joined.size >= MAX_CHANNELS_PER_CONN) return;
        let ch = channels.get(name); if (!ch) channels.set(name, ch = new Map());
        const by = typeof m.by === 'string' ? m.by.slice(0, 40) : null;
        ch.set(ws.id, { ws, by, presence: {}, upd: now });
        ws.joined.add(name);
        others(name, ws.id, { t: 'p', ch: name, peer: ws.id, by, presence: {} });
      }
      const ch = channels.get(name), list = [];
      ch.forEach((p, id) => list.push({ peer: id, by: p.by, presence: p.presence, age: now - p.upd }));
      send(ws, { t: 'snap', ch: name, list });
      return;
    }
    if (!ws.joined.has(name)) return;
    const me = channels.get(name).get(ws.id);
    if (m.t === 'leave') { leave(ws, name); return; }
    if (m.t === 'pres') {
      if (!m.patch || typeof m.patch !== 'object' || Array.isArray(m.patch)) return;
      const next = Object.assign({}, me.presence);
      for (const k of Object.keys(m.patch)) { if (m.patch[k] === null || m.patch[k] === undefined) delete next[k]; else next[k] = m.patch[k]; }
      if (JSON.stringify(next).length > MAX_PRESENCE_BYTES) return;
      me.presence = next; me.upd = now;
      others(name, ws.id, { t: 'p', ch: name, peer: ws.id, by: me.by, presence: next });
      return;
    }
    if (m.t === 'emit') {
      if (typeof m.topic !== 'string' || !NAME_RE.test(m.topic)) return;
      if (JSON.stringify(m.data === undefined ? null : m.data).length > MAX_EMIT_BYTES) return;
      others(name, ws.id, { t: 'm', ch: name, topic: m.topic, data: m.data, peer: ws.id, by: me.by });
    }
  });
  ws.on('close', () => { Array.from(ws.joined).forEach((n) => leave(ws, n)); });
  ws.on('error', () => {});
});

setInterval(() => {   // drop connections that went silent
  wss.clients.forEach((ws) => { if (!ws.alive) return ws.terminate(); ws.alive = false; ws.ping(); });
}, 30000);

server.listen(PORT, () => {
  console.log('Room server ready.');
  console.log('  This computer:   http://localhost:' + PORT);
  const nets = require('os').networkInterfaces();
  Object.keys(nets).forEach((n) => nets[n].forEach((a) => { if (a.family === 'IPv4' && !a.internal) console.log('  Same Wi-Fi/LAN:  http://' + a.address + ':' + PORT); }));
});