// Worm Hunt server — zero dependencies (Node >= 16).
// Run:  ADMIN_PASSWORD=yourSecret node server.js     (PORT optional, default 8787)
'use strict';
const http = require('http');
const crypto = require('crypto');
const fs = require('fs');
const path = require('path');

const PORT = +process.env.PORT || 8787;
const ADMIN_PASSWORD = process.env.ADMIN_PASSWORD || '';
const DATA_FILE = process.env.DATA_FILE || path.join(__dirname, 'data.json');
const ROOM_MAX = +process.env.ROOM_MAX || 20;
const WORLD = 5400;

if (!ADMIN_PASSWORD) console.warn('[!] ADMIN_PASSWORD is not set: the admin panel is DISABLED. Start with ADMIN_PASSWORD=...');

/* ---------------- persistent data ---------------- */
let db = { players: {} };
try { db = JSON.parse(fs.readFileSync(DATA_FILE, 'utf8')); if (!db.players) db.players = {}; } catch (e) {}
let saveTimer = null;
function saveSoon() {
  if (saveTimer) return;
  saveTimer = setTimeout(() => {
    saveTimer = null;
    try { fs.writeFileSync(DATA_FILE + '.tmp', JSON.stringify(db)); fs.renameSync(DATA_FILE + '.tmp', DATA_FILE); } catch (e) { console.error('save failed', e.message); }
  }, 800);
}
const cleanName = s => String(s || '').replace(/[<>&"'`]/g, '').trim().slice(0, 14) || 'Player';
const validId = s => typeof s === 'string' && /^[a-zA-Z0-9_-]{12,64}$/.test(s);

/* ---------------- minimal WebSocket (RFC 6455) ---------------- */
const GUID = '258EAFA5-E914-47DA-95CA-C5AB0DC85B11';
function frame(op, payload) {
  const len = payload.length;
  let head;
  if (len < 126) head = Buffer.from([0x80 | op, len]);
  else if (len < 65536) { head = Buffer.alloc(4); head[0] = 0x80 | op; head[1] = 126; head.writeUInt16BE(len, 2); }
  else { head = Buffer.alloc(10); head[0] = 0x80 | op; head[1] = 127; head.writeBigUInt64BE(BigInt(len), 2); }
  return Buffer.concat([head, payload]);
}
class Conn {
  constructor(sock) {
    this.sock = sock; this.buf = Buffer.alloc(0); this.alive = true; this.onmessage = null; this.onclose = null;
    sock.on('data', d => this.feed(d));
    sock.on('close', () => this.close());
    sock.on('error', () => this.close());
  }
  feed(d) {
    this.buf = Buffer.concat([this.buf, d]);
    if (this.buf.length > 70000) return this.close();
    for (;;) {
      const b = this.buf;
      if (b.length < 2) return;
      const op = b[0] & 0x0f, masked = !!(b[1] & 0x80);
      let len = b[1] & 0x7f, off = 2;
      if (len === 126) { if (b.length < 4) return; len = b.readUInt16BE(2); off = 4; }
      else if (len === 127) { return this.close(); }
      if (!masked) return this.close();
      if (b.length < off + 4 + len) return;
      const mask = b.slice(off, off + 4), data = Buffer.from(b.slice(off + 4, off + 4 + len));
      for (let i = 0; i < data.length; i++) data[i] ^= mask[i & 3];
      this.buf = b.slice(off + 4 + len);
      if (op === 8) return this.close();
      if (op === 9) { this.raw(frame(10, data)); continue; }
      if (op === 1 && this.onmessage) { try { this.onmessage(data.toString('utf8')); } catch (e) { console.error(e); } }
    }
  }
  raw(b) { if (this.alive) try { this.sock.write(b); } catch (e) {} }
  send(obj) { this.raw(frame(1, Buffer.from(typeof obj === 'string' ? obj : JSON.stringify(obj)))); }
  close() {
    if (!this.alive) return;
    this.alive = false;
    try { this.sock.end(frame(8, Buffer.alloc(0))); } catch (e) {}
    try { this.sock.destroy(); } catch (e) {}
    if (this.onclose) this.onclose();
  }
}

/* ---------------- game rooms ---------------- */
const clients = new Map();   // playerId -> client
const rooms = [];            // {id, members:Set<client>}
function findRoom() {
  for (const r of rooms) if (r.members.size < ROOM_MAX) return r;
  const r = { id: rooms.length + 1, members: new Set() };
  rooms.push(r); return r;
}
function broadcast(room, obj, except) {
  const msg = JSON.stringify(obj);
  for (const c of room.members) if (c !== except) c.conn.send(msg);
}
function leaveRoom(c) {
  if (!c.room) return;
  c.room.members.delete(c);
  broadcast(c.room, { t: 'leave', id: c.pid });
  c.room = null; c.state = null;
}
function rec(id, name) {
  let p = db.players[id];
  if (!p) { p = db.players[id] = { id, name, first: Date.now(), banned: false, reason: '', pending: [], best: 0, games: 0 }; }
  p.name = name; p.last = Date.now();
  return p;
}
function profileMsg(p) { return { banned: p.banned, reason: p.reason, gifts: p.pending }; }

function onSocket(conn) {
  const c = { conn, pid: null, room: null, state: null, msgCount: 0, msgReset: Date.now() };
  conn.onclose = () => {
    leaveRoom(c);
    if (c.pid && clients.get(c.pid) === c) clients.delete(c.pid);
  };
  conn.onmessage = txt => {
    const now = Date.now();
    if (now - c.msgReset > 1000) { c.msgReset = now; c.msgCount = 0; }
    if (++c.msgCount > 40) return;               // flood protection
    if (txt.length > 4000) return;
    let m; try { m = JSON.parse(txt); } catch (e) { return; }
    if (!m || typeof m.t !== 'string') return;

    if (m.t === 'hello') {
      if (!validId(m.id)) return conn.close();
      const p = rec(m.id, cleanName(m.name));
      if (p.banned) { conn.send({ t: 'banned', reason: p.reason || '' }); saveSoon(); return setTimeout(() => conn.close(), 200); }
      const old = clients.get(m.id);
      if (old && old !== c) old.conn.close();
      c.pid = m.id; c.p = p; clients.set(m.id, c);
      conn.send({ t: 'welcome', you: m.id, gifts: p.pending, online: clients.size });
      saveSoon(); return;
    }
    if (!c.pid) return;
    const p = c.p;

    if (m.t === 'rename') { p.name = cleanName(m.name); saveSoon(); if (c.room) broadcast(c.room, { t: 'name', id: c.pid, name: p.name }, c); return; }
    if (m.t === 'ack') {
      const ids = Array.isArray(m.ids) ? m.ids : [];
      p.pending = p.pending.filter(g => !ids.includes(g.id)); saveSoon(); return;
    }
    if (m.t === 'join') {
      if (p.banned) return;
      leaveRoom(c);
      const r = findRoom(); r.members.add(c); c.room = r;
      p.games++; saveSoon();
      const others = [];
      for (const o of r.members) if (o !== c && o.state) others.push({ id: o.pid, name: o.p.name, ...o.state });
      conn.send({ t: 'joined', room: r.id, players: others });
      return;
    }
    if (m.t === 'leave') { leaveRoom(c); return; }
    if (m.t === 'st' && c.room) {
      // client position/state relay. Values are clamped, nothing else is trusted.
      const n = v => Math.max(0, Math.min(WORLD, +v || 0));
      const s = {
        x: Math.round(n(m.x)), y: Math.round(n(m.y)),
        a: Math.round((+m.a || 0) * 100) / 100,
        sc: Math.max(0, Math.min(99999, m.sc | 0)),
        b: m.b ? 1 : 0, sk: String(m.sk || 'classic').slice(0, 16), ac: String(m.ac || 'none').slice(0, 12), fc: String(m.fc || 'smile').slice(0, 10),
      };
      c.state = s;
      if (s.sc > p.best) { p.best = s.sc; saveSoon(); }
      broadcast(c.room, { t: 'st', id: c.pid, name: p.name, ...s }, c);
      return;
    }
    if (m.t === 'die' && c.room) { broadcast(c.room, { t: 'die', id: c.pid, by: m.by ? String(m.by).slice(0, 40) : '' }, c); c.state = null; return; }
    if (m.t === 'chat' && c.room) { broadcast(c.room, { t: 'chat', id: c.pid, name: p.name, msg: String(m.msg || '').replace(/[<>]/g, '').slice(0, 80) }); return; }
  };
}

/* ---------------- HTTP: admin panel + API ---------------- */
function adminOk(req) {
  if (!ADMIN_PASSWORD) return false;
  const given = String(req.headers['x-admin'] || '');
  const a = Buffer.from(given), b = Buffer.from(ADMIN_PASSWORD);
  return a.length === b.length && crypto.timingSafeEqual(a, b);
}
function body(req) {
  return new Promise(res => {
    let s = ''; req.on('data', d => { s += d; if (s.length > 20000) req.destroy(); });
    req.on('end', () => { try { res(JSON.parse(s || '{}')); } catch (e) { res({}); } });
  });
}
const json = (res, code, obj) => { res.writeHead(code, { 'content-type': 'application/json; charset=utf-8', 'cache-control': 'no-store' }); res.end(JSON.stringify(obj)); };
let giftSeq = Date.now();
function giveGift(p, g) {
  const gift = { id: 'g' + (giftSeq++), c: Math.max(0, Math.min(1e6, g.c | 0)), g: Math.max(0, Math.min(1e5, g.g | 0)), skin: g.skin ? String(g.skin).slice(0, 20) : '', msg: String(g.msg || '').replace(/[<>]/g, '').slice(0, 80) };
  if (!gift.c && !gift.g && !gift.skin) return false;
  p.pending.push(gift);
  const live = clients.get(p.id);
  if (live) live.conn.send({ t: 'gift', gifts: [gift] });
  return true;
}

const server = http.createServer(async (req, res) => {
  const url = req.url.split('?')[0];
  if (url === '/health') { res.writeHead(200, { 'content-type': 'text/plain' }); return res.end('Worm Hunt server OK'); }
  const STATIC = { '/manifest.webmanifest': 'application/manifest+json', '/sw.js': 'text/javascript', '/icon-192.png': 'image/png', '/icon-512.png': 'image/png', '/icon-maskable-512.png': 'image/png' };
  if (STATIC[url]) {
    try { const buf = fs.readFileSync(path.join(__dirname, url.slice(1))); res.writeHead(200, { 'content-type': STATIC[url], 'cache-control': 'no-cache' }); return res.end(buf); }
    catch (e) { res.writeHead(404); return res.end('not found'); }
  }
  if (url === '/' || url === '/play' || url === '/index.html') {
    try { const html = fs.readFileSync(path.join(__dirname, 'game.html')); res.writeHead(200, { 'content-type': 'text/html; charset=utf-8', 'cache-control': 'no-cache' }); return res.end(html); }
    catch (e) { res.writeHead(200, { 'content-type': 'text/plain' }); return res.end('Worm Hunt server OK (game.html not uploaded yet)'); }
  }
  if (url === '/admin') {
    try { const h = fs.readFileSync(path.join(__dirname, 'admin.html')); res.writeHead(200, { 'content-type': 'text/html; charset=utf-8' }); return res.end(h); }
    catch (e) { res.writeHead(500); return res.end('admin.html missing'); }
  }
  if (url.startsWith('/api/')) {
    if (!adminOk(req)) return json(res, 401, { error: 'unauthorized' });
    if (url === '/api/players' && req.method === 'GET') {
      const list = Object.values(db.players).map(p => ({ id: p.id, name: p.name, banned: p.banned, reason: p.reason, last: p.last, first: p.first, best: p.best, games: p.games, pending: p.pending.length, online: clients.has(p.id), playing: !!(clients.get(p.id) && clients.get(p.id).room) }));
      list.sort((a, b) => (b.online - a.online) || ((b.last || 0) - (a.last || 0)));
      return json(res, 200, { players: list, online: clients.size, rooms: rooms.map(r => ({ id: r.id, n: r.members.size })) });
    }
    if (req.method !== 'POST') return json(res, 405, { error: 'method' });
    const b = await body(req);
    if (url === '/api/ban' || url === '/api/unban') {
      const p = db.players[b.id]; if (!p) return json(res, 404, { error: 'no such player' });
      p.banned = url === '/api/ban'; p.reason = p.banned ? String(b.reason || '').slice(0, 80) : '';
      const live = clients.get(p.id);
      if (live && p.banned) { live.conn.send({ t: 'banned', reason: p.reason }); setTimeout(() => live.conn.close(), 200); }
      saveSoon(); return json(res, 200, { ok: true });
    }
    if (url === '/api/kick') { const live = clients.get(b.id); if (live) { live.conn.send({ t: 'kicked' }); setTimeout(() => live.conn.close(), 200); } return json(res, 200, { ok: !!live }); }
    if (url === '/api/gift') {
      let n = 0;
      if (b.all) { for (const p of Object.values(db.players)) if (!p.banned && giveGift(p, b)) n++; }
      else { const p = db.players[b.id]; if (!p) return json(res, 404, { error: 'no such player' }); if (giveGift(p, b)) n = 1; }
      saveSoon(); return json(res, 200, { ok: true, sent: n });
    }
    if (url === '/api/delete') { delete db.players[b.id]; const live = clients.get(b.id); if (live) live.conn.close(); saveSoon(); return json(res, 200, { ok: true }); }
    return json(res, 404, { error: 'not found' });
  }
  res.writeHead(404); res.end('not found');
});
server.on('upgrade', (req, sock) => {
  const key = req.headers['sec-websocket-key'];
  if (!key || String(req.headers.upgrade).toLowerCase() !== 'websocket') { sock.destroy(); return; }
  const accept = crypto.createHash('sha1').update(key + GUID).digest('base64');
  sock.write('HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: ' + accept + '\r\n\r\n');
  sock.setNoDelay(true);
  onSocket(new Conn(sock));
});
// keep-alive pings (also keeps proxies from dropping idle sockets)
setInterval(() => { for (const c of clients.values()) c.conn.raw(frame(9, Buffer.from('p'))); }, 25000);
server.listen(PORT, () => console.log('Worm Hunt server listening on :' + PORT + (ADMIN_PASSWORD ? '  (admin: /admin)' : '')));
process.on('SIGTERM', () => { try { fs.writeFileSync(DATA_FILE, JSON.stringify(db)); } catch (e) {} process.exit(0); });
