'use strict';
// Сервер «СКАУТЫ» v4: комнаты + общая комната на 30 (15 на 15) + аккаунты (ник/пароль, MongoDB Atlas).
// Что делает: комнаты по коду (до 12 игроков), стабильные id игроков (pid) с переподключением,
// защита от дублей, устаревших пакетов (seq/epoch), последнее состояние каждого игрока (снимок для новичка),
// передача хоста, серверный учёт здоровья и смертей в боях игрок-против-игрока (с проверками), сердцебиение.
const http = require('http');
const crypto = require('crypto');
const { Server } = require('socket.io');

const PORT = process.env.PORT || 3000;
const MAX_PLAYERS = 12;          // частная комната (по коду)
const PUB_MAX = 30;              // общая комната: 15 + 15
const PUB_TEAM = 15;             // мест в одной команде общей комнаты
const PUB_TICK_MS = 100;         // общая комната: состояния игроков рассылаются пачкой 10 раз в секунду
// Параметры боя общей комнаты (одинаковые у всех; карта строится по seed комнаты)
const PUB_MATCH_MS = 603000;     // общая комната: бой идёт 600 с (+3 с); следующему вошедшему начинается новый раунд
const PUB_OPTS = { map: 'gostomel', mode: 'dm', win: 100, time: 600, tod: 'day', wx: 'clear', diff: 'normal', pub: true };
const GRACE_MS = 30000;          // сколько держим место после обрыва связи
const MAX_PKT_PER_SEC = 45;      // защита от флуда состоянием
const MAX_DMG_PER_CLAIM = 220;
const MAX_DMG_PER_SEC = 700;
const MAX_RANGE = 900;           // максимальная дистанция попадания, м
const rooms = new Map();         // code -> room

/* ====================== АККАУНТЫ (ник + пароль, хранение в MongoDB Atlas) ======================
   Переменная окружения MONGODB_URI — строка подключения к MongoDB Atlas.
   Без неё аккаунты выключены (игра и сетевые комнаты работают как раньше).
   ALLOW_MEMORY_DB=1 — только для проверки: аккаунты живут в памяти и пропадают при перезапуске. */
const MONGODB_URI = process.env.MONGODB_URI || '';
const MONGODB_DB = process.env.MONGODB_DB || 'skauty';
const ALLOW_MEMORY_DB = process.env.ALLOW_MEMORY_DB === '1';
const SESSION_TTL = 365 * 24 * 3600 * 1000;
const MAX_SESSIONS = 8;
const NICK_RE = /^[\p{L}\p{N}_.\-]{3,14}$/u;
const ID_RE = /^[a-zA-Z0-9_.\-]{1,32}$/;

const sha256 = s => crypto.createHash('sha256').update(s).digest('hex');
const newToken = () => crypto.randomBytes(32).toString('base64url');
const scryptAsync = (pw, saltHex) => new Promise((resolve, reject) =>
  crypto.scrypt(pw, Buffer.from(saltHex, 'hex'), 64, { N: 16384, r: 8, p: 1 }, (e, k) => (e ? reject(e) : resolve(k))));
async function makeHash(pw) { const salt = crypto.randomBytes(16).toString('hex'); const h = await scryptAsync(pw, salt); return { salt, hash: h.toString('hex') }; }
async function checkPw(pw, salt, hashHex) {
  const h = await scryptAsync(pw, salt), a = Buffer.from(hashHex, 'hex');
  return a.length === h.length && crypto.timingSafeEqual(a, h);
}
const DUMMY_SALT = crypto.randomBytes(16).toString('hex');

/* ---- ограничение частоты запросов ---- */
const buckets = new Map();
function hit(key, limit, windowMs) {
  const now = Date.now();
  let b = buckets.get(key);
  if (!b || now > b.reset) { b = { n: 0, reset: now + windowMs }; buckets.set(key, b); }
  b.n++;
  return b.n <= limit;
}
const bucketCount = key => { const b = buckets.get(key); return b && Date.now() <= b.reset ? b.n : 0; };
setInterval(() => { const now = Date.now(); for (const [k, b] of buckets) if (now > b.reset) buckets.delete(k); }, 60000);

/* ---- проверка и очистка данных прогресса (только известные поля, числа в границах) ---- */
const num = (x, min, max) => (typeof x === 'number' && Number.isFinite(x) ? Math.max(min, Math.min(max, Math.floor(x))) : null);
const idStr = s => (typeof s === 'string' && ID_RE.test(s) ? s : null);
function idList(a) {
  if (!Array.isArray(a)) return null;
  const out = [];
  for (const x of a) { if (idStr(x) && !out.includes(x)) out.push(x); if (out.length >= 300) break; }
  return out.sort();
}
function cleanData(d) {
  const o = {};
  if (!d || typeof d !== 'object' || Array.isArray(d)) return o;
  let v;
  if ((v = num(d.wallet, 0, 1e9)) !== null) o.wallet = v;
  if ((v = idList(d.owned)) !== null) o.owned = v;
  if ((v = num(d.iwallet, 0, 1e9)) !== null) o.iwallet = v;
  if ((v = idList(d.iowned)) !== null) o.iowned = v;
  if ((v = idStr(d.char)) !== null) o.char = v;
  if ((v = idStr(d.ichar)) !== null) o.ichar = v;
  if ((v = idStr(d.veh)) !== null) o.veh = v;
  if (d.prof && typeof d.prof === 'object') {
    const p = {};
    if (typeof d.prof.nick === 'string') p.nick = d.prof.nick.replace(/[<>&"']/g, '').slice(0, 14);
    if ((v = num(d.prof.xp, 0, 1e9)) !== null) p.xp = v;
    if (Object.keys(p).length) o.prof = p;
  }
  if (d.sel && typeof d.sel === 'object') {
    const s = {};
    for (const k of ['primary', 'side', 'role']) if ((v = idStr(d.sel[k])) !== null) s[k] = v;
    if ((v = num(d.sel.brig, 0, 2)) !== null) s.brig = v;
    if (Object.keys(s).length) o.sel = s;
  }
  return o;
}
const canon = o => JSON.stringify(cleanData(o));

/* ---- хранилища ---- */
function makeMemoryStore() {
  const users = new Map(), bySession = new Map();
  const clone = x => JSON.parse(JSON.stringify(x));
  return {
    kind: 'memory',
    status: () => 'в памяти (ТОЛЬКО ДЛЯ ПРОВЕРКИ, данные пропадут при перезапуске)',
    ready: async () => true,
    async create(u) {
      if (users.has(u._id)) { const e = new Error('dup'); e.code = 11000; throw e; }
      users.set(u._id, clone(u));
      for (const s of u.sessions) bySession.set(s.th, u._id);
    },
    async get(key) { const u = users.get(key); return u ? clone(u) : null; },
    async getBySession(th) { const k = bySession.get(th); const u = k && users.get(k); return u ? clone(u) : null; },
    async addSession(key, s) {
      const u = users.get(key); if (!u) return;
      u.sessions.push(s); u.lastLogin = Date.now();
      while (u.sessions.length > MAX_SESSIONS) bySession.delete(u.sessions.shift().th);
      bySession.set(s.th, key);
    },
    async removeSession(key, th) {
      const u = users.get(key); if (!u) return;
      u.sessions = u.sessions.filter(s => s.th !== th); bySession.delete(th);
    },
    async saveData(key, th, baseRev, data) {
      const u = users.get(key);
      if (!u || u.rev !== baseRev || !u.sessions.some(s => s.th === th)) return null;
      u.data = data; u.rev++; u.updated = Date.now();
      return clone(u);
    },
  };
}

function makeMongoStore(uri) {
  let col = null, connecting = false, err = 'подключаюсь…';
  async function connect() {
    if (col || connecting) return;
    connecting = true;
    try {
      const { MongoClient } = require('mongodb');
      const client = new MongoClient(uri, { serverSelectionTimeoutMS: 10000, maxPoolSize: 5 });
      await client.connect();
      const c = client.db(MONGODB_DB).collection('users');
      await c.createIndex({ 'sessions.th': 1 });
      col = c; err = '';
      console.log('MongoDB подключена, база "' + MONGODB_DB + '"');
    } catch (e) {
      err = String((e && e.message) || e).split('\n')[0].slice(0, 220);
      console.error('MongoDB: не удалось подключиться:', err);
      setTimeout(connect, 20000);
    } finally { connecting = false; }
  }
  connect();
  const unwrap = r => (r && typeof r === 'object' && 'ok' in r && 'value' in r ? r.value : r) || null;
  return {
    kind: 'mongo',
    status: () => (col ? 'MongoDB подключена' : 'MongoDB ОШИБКА: ' + err),
    ready: async () => !!col,
    async create(u) { await col.insertOne(u); },
    async get(key) { return col.findOne({ _id: key }); },
    async getBySession(th) { return col.findOne({ 'sessions.th': th }); },
    async addSession(key, s) {
      await col.updateOne({ _id: key }, { $push: { sessions: { $each: [s], $slice: -MAX_SESSIONS } }, $set: { lastLogin: Date.now() } });
    },
    async removeSession(key, th) { await col.updateOne({ _id: key }, { $pull: { sessions: { th } } }); },
    async saveData(key, th, baseRev, data) {
      const r = await col.findOneAndUpdate(
        { _id: key, rev: baseRev, 'sessions.th': th },
        { $set: { data, updated: Date.now() }, $inc: { rev: 1 } },
        { returnDocument: 'after' });
      return unwrap(r);
    },
  };
}

const accounts = MONGODB_URI ? makeMongoStore(MONGODB_URI) : (ALLOW_MEMORY_DB ? makeMemoryStore() : null);
if (!accounts) console.warn('ВНИМАНИЕ: MONGODB_URI не задана — аккаунты выключены. Игра и комнаты работают как обычно.');

const CORS = {
  'Access-Control-Allow-Origin': '*',
  'Access-Control-Allow-Methods': 'GET, POST, OPTIONS',
  'Access-Control-Allow-Headers': 'Content-Type',
  'Access-Control-Max-Age': '86400',
};
function sendJson(res, status, obj) {
  res.writeHead(status, Object.assign({ 'Content-Type': 'application/json; charset=utf-8', 'Cache-Control': 'no-store' }, CORS));
  res.end(JSON.stringify(obj));
}
const fail = (res, status, code, error) => sendJson(res, status, { ok: false, code, error });
function clientIp(req) {
  const x = String(req.headers['x-forwarded-for'] || '').split(',')[0].trim();
  return x || (req.socket && req.socket.remoteAddress) || '?';
}
function readBody(req, limit) {
  return new Promise((resolve, reject) => {
    let size = 0, big = false; const chunks = [];
    req.on('data', c => { size += c.length; if (size > limit) big = true; else chunks.push(c); });
    req.on('end', () => (big ? reject(Object.assign(new Error('big'), { big: true })) : resolve(Buffer.concat(chunks).toString('utf8'))));
    req.on('error', reject);
  });
}
async function authToken(body) {
  const token = typeof body.token === 'string' ? body.token : '';
  if (token.length < 20 || token.length > 100) return null;
  const th = sha256(token);
  const u = await accounts.getBySession(th);
  if (!u) return null;
  const s = (u.sessions || []).find(x => x.th === th);
  if (!s || Date.now() - s.at > SESSION_TTL) return null;
  return { u, th };
}
const parseNick = b => String((b && b.nick) == null ? '' : b.nick).normalize('NFC').trim();
const parsePw = b => String((b && b.password) == null ? '' : b.password);

async function handleApi(req, res, path) {
  if (path === '/api/status') return sendJson(res, 200, { ok: true, accounts: !!accounts, kind: accounts ? accounts.kind : 'off', db: accounts ? accounts.status() : 'выключены' });
  if (req.method !== 'POST') return fail(res, 405, 'bad_req', 'Нужен POST');
  const ip = clientIp(req);
  if (!hit('ip:' + ip, 120, 60000)) return fail(res, 429, 'rate', 'Слишком много запросов, подожди минуту');
  if (!accounts) return fail(res, 503, 'off', 'Аккаунты на сервере не настроены');
  if (!(await accounts.ready())) return fail(res, 503, 'db', 'База данных пока недоступна, попробуй через минуту');
  let body;
  try { body = JSON.parse((await readBody(req, 32768)) || '{}'); } catch (e) {
    if (e && e.big) return fail(res, 413, 'bad_req', 'Слишком большой запрос');
    return fail(res, 400, 'bad_req', 'Неверный запрос');
  }
  if (!body || typeof body !== 'object') return fail(res, 400, 'bad_req', 'Неверный запрос');

  if (path === '/api/register') {
    const nick = parseNick(body), pw = parsePw(body);
    if (!NICK_RE.test(nick)) return fail(res, 200, 'bad_nick', 'Ник: 3–14 символов, буквы, цифры, _ . -');
    if (pw.length < 6 || pw.length > 64) return fail(res, 200, 'bad_pass', 'Пароль: от 6 до 64 символов');
    if (!hit('reg:' + ip, 8, 3600000)) return fail(res, 429, 'rate', 'Слишком много регистраций, попробуй позже');
    const key = nick.toLowerCase();
    if (await accounts.get(key)) return fail(res, 200, 'nick_taken', 'Этот ник уже занят');
    const { salt, hash } = await makeHash(pw);
    const token = newToken(), data = cleanData(body.data), now = Date.now();
    const doc = { _id: key, nick, salt, hash, created: now, lastLogin: now, rev: 1, data, sessions: [{ th: sha256(token), at: now }] };
    try { await accounts.create(doc); } catch (e) {
      if (e && (e.code === 11000 || e.code === 'DUP')) return fail(res, 200, 'nick_taken', 'Этот ник уже занят');
      throw e;
    }
    console.log('Новый аккаунт:', nick);
    return sendJson(res, 200, { ok: true, token, nick, rev: 1, data });
  }

  if (path === '/api/login') {
    const nick = parseNick(body), pw = parsePw(body), key = nick.toLowerCase();
    if (!NICK_RE.test(nick) || !pw || pw.length > 64) return fail(res, 200, 'bad_creds', 'Неверный ник или пароль');
    if (!hit('lg:' + ip, 40, 900000) || bucketCount('lf:' + key) >= 12) return fail(res, 429, 'rate', 'Слишком много попыток, подожди 15 минут');
    const u = await accounts.get(key);
    let ok = false;
    if (u) ok = await checkPw(pw, u.salt, u.hash);
    else await scryptAsync(pw, DUMMY_SALT);
    if (!ok) { hit('lf:' + key, 1e9, 900000); return fail(res, 200, 'bad_creds', 'Неверный ник или пароль'); }
    buckets.delete('lf:' + key);
    const token = newToken();
    await accounts.addSession(key, { th: sha256(token), at: Date.now() });
    return sendJson(res, 200, { ok: true, token, nick: u.nick, rev: u.rev, data: u.data || {} });
  }

  if (path === '/api/pull' || path === '/api/sync' || path === '/api/logout') {
    const a = await authToken(body);
    if (path === '/api/logout') {
      if (a) await accounts.removeSession(a.u._id, a.th);
      return sendJson(res, 200, { ok: true });
    }
    if (!a) return fail(res, 401, 'auth', 'Сессия истекла — войди снова');
    const u = a.u;
    if (path === '/api/pull') return sendJson(res, 200, { ok: true, nick: u.nick, rev: u.rev, data: u.data || {} });
    // sync
    if (!hit('sy:' + a.th, 60, 60000)) return fail(res, 429, 'rate', 'Слишком часто');
    const baseRev = num(body.rev, 0, 1e12);
    if (baseRev === null) return fail(res, 400, 'bad_req', 'Неверный запрос');
    const data = cleanData(body.data), cur = u.data || {};
    const same = canon(data) === canon(cur);
    if (u.rev !== baseRev) return same ? sendJson(res, 200, { ok: true, rev: u.rev }) : sendJson(res, 200, { ok: false, conflict: true, code: 'conflict', rev: u.rev, data: cur });
    if (same) return sendJson(res, 200, { ok: true, rev: u.rev });
    const nu = await accounts.saveData(u._id, a.th, baseRev, data);
    if (nu) return sendJson(res, 200, { ok: true, rev: nu.rev });
    const now2 = await accounts.get(u._id);
    if (!now2) return fail(res, 401, 'auth', 'Сессия истекла — войди снова');
    return sendJson(res, 200, { ok: false, conflict: true, code: 'conflict', rev: now2.rev, data: now2.data || {} });
  }
  return fail(res, 404, 'bad_req', 'Нет такого запроса');
}

const httpServer = http.createServer((req, res) => {
  const path = String(req.url || '/').split('?')[0];
  if (req.method === 'OPTIONS') { res.writeHead(204, CORS); return res.end(); }
  if (path === '/' || path === '/health') {
    res.writeHead(200, Object.assign({ 'Content-Type': 'text/plain; charset=utf-8' }, CORS));
    let pub = 0; for (const r of rooms.values()) if (r.pub) pub += r.players.size;
    return res.end('SKAUTY server OK v7. Rooms: ' + rooms.size + ' (в общих: ' + pub + ' игроков). Accounts: ' + (accounts ? accounts.status() : 'выключены (нет MONGODB_URI)'));
  }
  if (path.startsWith('/api/')) {
    handleApi(req, res, path).catch(e => {
      console.error('api error:', (e && e.stack) || e);
      if (!res.headersSent) fail(res, 500, 'server', 'Ошибка сервера');
    });
    return;
  }
  res.writeHead(404); res.end();
});

const io = new Server(httpServer, {
  cors: { origin: '*', methods: ['GET', 'POST'] },
  transports: ['websocket', 'polling'],
  pingInterval: 10000,
  pingTimeout: 25000,
  maxHttpBufferSize: 1e6,
});

const cleanName = n => String(n == null ? 'Игрок' : n).replace(/[<>]/g, '').trim().slice(0, 14) || 'Игрок';
const cleanPid = p => String(p == null ? '' : p).replace(/[^a-zA-Z0-9_-]/g, '').slice(0, 24);
const ack = (cb, data) => { if (typeof cb === 'function') cb(data); };

function newCode() {
  for (let i = 0; i < 200; i++) {
    const c = String(10000 + Math.floor(Math.random() * 90000));
    if (!rooms.has(c)) return c;
  }
  return null;
}
function rosterOf(room) {
  return {
    host: room.host,
    bh: room.bh || null, bg: room.bg | 0,
    max: room.max || MAX_PLAYERS,
    pub: !!room.pub,
    players: [...room.players.values()].map(p => ({ id: p.pid, name: p.name, team: p.team, offline: !!p.offline })),
  };
}
function sendRoster(room) { io.to(room.code).emit('room:roster', rosterOf(room)); }
function snapshotOf(room, exceptPid) {
  const out = [];
  for (const p of room.players.values()) if (p.pid !== exceptPid && p.last) out.push(Object.assign({ id: p.pid, hp: p.hp, alive: p.alive }, p.last));
  return out;
}
/** Ведущий ботов: клиент, который считает ИИ общих ботов. bg — «поколение»: при смене ведущего id ботов меняются. */
function setBh(room, pid) { room.bh = pid || null; room.bg = ((room.bg | 0) % 90) + 1; room.botTs = Date.now(); }
function pickHost(room) {
  for (const p of room.players.values()) if (!p.offline) return p.pid;
  return room.players.size ? room.players.keys().next().value : null;
}
function removePlayer(room, pid, reason) {
  const p = room.players.get(pid);
  if (!p) return;
  if (p.timer) clearTimeout(p.timer);
  room.players.delete(pid);
  if (room.dirty) room.dirty.delete(pid);
  io.to(room.code).emit('player:left', { id: pid, reason: reason || 'left' });
  if (room.players.size === 0) { rooms.delete(room.code); return; }
  if (room.host === pid) room.host = pickHost(room);
  if (room.bh === pid) setBh(room, pickHost(room));
  sendRoster(room);
}
function leave(socket, reason) {
  const code = socket.data.room, pid = socket.data.pid;
  socket.data.room = null;
  if (!code) return;
  socket.leave(code);
  const room = rooms.get(code);
  if (!room) return;
  const p = room.players.get(pid);
  if (p && p.sid === socket.id) removePlayer(room, pid, reason);
}
function goOffline(socket) {
  const code = socket.data.room, pid = socket.data.pid;
  if (!code) return;
  const room = rooms.get(code);
  if (!room) return;
  const p = room.players.get(pid);
  if (!p || p.sid !== socket.id) return;
  p.offline = true;
  io.to(code).emit('player:offline', { id: pid });
  if (room.host === pid) { const h = pickHost(room); if (h && h !== pid) room.host = h; }
  if (room.bh === pid) { const h = pickHost(room); if (h && h !== pid) setBh(room, h); }
  sendRoster(room);
  p.timer = setTimeout(() => removePlayer(room, pid, 'timeout'), GRACE_MS);
}

// Разрешены только известные поля; числа ограничены, чтобы мусор не ломал клиентов.
const fnum = (v, lim) => { v = Number(v); return Number.isFinite(v) ? Math.max(-lim, Math.min(lim, v)) : 0; };
const cleanBid = s => { s = String(s == null ? '' : s); return /^b\d{1,6}$/.test(s) ? s : ''; };
const cleanVid = s => { s = String(s == null ? '' : s); return /^v\d{1,7}$/.test(s) ? s : ''; };
const cleanBy = s => { s = String(s == null ? '' : s); return /^[bp][a-zA-Z0-9_-]{1,24}$/.test(s) ? s : ''; };
const BH_STALE_MS = 2500;        // столько без пакетов ботов — ведущего можно сменить
const NUM = ['x', 'y', 'z', 'yaw', 'pitch', 'vx', 'vy', 'vz', 'hp', 'lean'];
function sanitizeState(d) {
  if (!d || typeof d !== 'object') return null;
  const o = {};
  for (const k of NUM) {
    const v = Number(d[k]);
    if (Number.isFinite(v)) o[k] = Math.max(-1e5, Math.min(1e5, v));
  }
  o.team = (d.team | 0) === 1 ? 1 : 0;
  o.stance = Math.max(0, Math.min(2, d.stance | 0));
  o.alive = d.alive !== false;
  o.aim = !!d.aim; o.fire = !!d.fire; o.run = !!d.run; o.rl = !!d.rl;
  o.name = cleanName(d.name);
  if (d.sk === 'classic' || d.sk === 'glb1' || d.sk === 'glb2') o.sk = d.sk;
  if (Array.isArray(d.dr) && d.dr.length === 5) o.dr = d.dr.map(v => fnum(v, 1e5));
  if (typeof d.w === 'string') o.w = d.w.slice(0, 24);
  const seq = Number(d.seq); if (Number.isFinite(seq)) o.seq = seq | 0;
  const ts = Number(d.ts); if (Number.isFinite(ts)) o.ts = ts;
  if (typeof d.ep === 'string') o.ep = d.ep.slice(0, 12);
  return o;
}

const teamCount = (room, t) => { let n = 0; for (const p of room.players.values()) if ((p.team | 0) === t) n++; return n; };
function newPublicRoom() {
  for (let n = 1; n <= 99; n++) {
    const code = String(n).padStart(5, '0');
    if (rooms.has(code)) continue;
    const room = { code, host: null, players: new Map(), pub: true, max: PUB_MAX, dirty: new Map(),
      match: { seed: 1 + Math.floor(Math.random() * 1e9), opts: Object.assign({}, PUB_OPTS), t0: Date.now() } };
    rooms.set(code, room);
    return room;
  }
  return null;
}

/** Общая комната: бой кончился (время вышло) — следующий вошедший начинает новый раунд с новым стартовым временем. */
function freshRound(room) {
  if (room.pub && room.match && Date.now() - (room.match.t0 || 0) > PUB_MATCH_MS)
    room.match = { seed: 1 + Math.floor(Math.random() * 1e9), opts: Object.assign({}, PUB_OPTS), t0: Date.now() };
}
function joinRoom(socket, room, pid, name, team, cb) {
  freshRound(room);
  let p = room.players.get(pid);
  if (p) {
    // тот же игрок заходит снова (переподключение или второй клиент): старое соединение вытесняем
    if (p.timer) { clearTimeout(p.timer); p.timer = null; }
    if (p.sid && p.sid !== socket.id) {
      const old = io.sockets.sockets.get(p.sid);
      if (old) { old.data.room = null; old.leave(room.code); old.emit('room:kicked', { reason: 'Вход с другого устройства' }); }
    }
    p.sid = socket.id; p.offline = false; p.name = name;
  } else {
    const cap = room.max || MAX_PLAYERS;
    if (room.players.size >= cap) return ack(cb, { ok: false, error: 'Комната заполнена (' + cap + '/' + cap + ')' });
    if (room.pub) {                                   // общая комната: не больше 15 в команде, при нехватке мест — в другую команду
      if (teamCount(room, team) >= PUB_TEAM) team = 1 - team;
      if (teamCount(room, team) >= PUB_TEAM) return ack(cb, { ok: false, error: 'Комната заполнена (15 на 15)' });
    }
    p = { pid, sid: socket.id, name, team, alive: true, hp: 100, last: null, seq: -1, ep: '', offline: false, timer: null, win: { t: 0, dmg: 0 }, pkt: { t: 0, n: 0 }, bpk: { t: 0, n: 0 }, gpk: { t: 0, n: 0 }, bwin: { t: 0, dmg: 0 } };
    room.players.set(pid, p);
  }
  if (!room.host) room.host = pid;
  if (!room.bh || !room.players.has(room.bh)) setBh(room, pid);
  socket.join(room.code);
  socket.data.room = room.code; socket.data.pid = pid;
  ack(cb, Object.assign({ ok: true, code: room.code, pid, team: p.team, match: room.match, snapshot: snapshotOf(room, pid) }, rosterOf(room)));
  sendRoster(room);
  if (room.match) socket.emit('match:start', room.match); // матч уже идёт — подключаем к нему
}

io.on('connection', socket => {
  socket.data.room = null; socket.data.pid = '';

  socket.on('net:ping', (t, cb) => ack(cb, { t, st: Date.now() }));

  socket.on('room:create', (data, cb) => {
    leave(socket, 'left');
    const pid = cleanPid(data && data.pid) || socket.id;
    const code = newCode();
    if (!code) return ack(cb, { ok: false, error: 'Нет свободных комнат' });
    const room = { code, host: pid, players: new Map(), match: null };
    rooms.set(code, room);
    joinRoom(socket, room, pid, cleanName(data && data.name), (data && data.team | 0) === 1 ? 1 : 0, cb);
  });

  socket.on('room:join', (data, cb) => {
    const code = String((data && data.code) || '').replace(/\D/g, '').slice(0, 5);
    const room = rooms.get(code);
    if (!room) return ack(cb, { ok: false, error: 'Комната не найдена' });
    const pid = cleanPid(data && data.pid) || socket.id;
    if (socket.data.room && socket.data.room !== code) leave(socket, 'left');
    joinRoom(socket, room, pid, cleanName(data && data.name), (data && data.team | 0) === 1 ? 1 : 0, cb);
  });

  // Общая комната: один вход для всех. Сервер сам находит комнату с местом и делит игроков 15 на 15.
  socket.on('room:public', (data, cb) => {
    leave(socket, 'left');
    const pid = cleanPid(data && data.pid) || socket.id;
    const want = (data && data.team | 0) === 1 ? 1 : 0;
    let room = null;
    for (const r of rooms.values()) if (r.pub && r.players.has(pid)) { room = r; break; }   // возвращаем в ту же комнату
    if (!room) for (const r of rooms.values()) if (r.pub && r.players.size < r.max && (teamCount(r, 0) < PUB_TEAM || teamCount(r, 1) < PUB_TEAM)) { room = r; break; }
    if (!room) room = newPublicRoom();
    if (!room) return ack(cb, { ok: false, error: 'Нет свободных общих комнат' });
    joinRoom(socket, room, pid, cleanName(data && data.name), want, cb);
  });

  // Общая комната: бой идёт всегда; после окончания матча игрок просит вступить в него снова.
  socket.on('match:get', (data, cb) => {
    const room = rooms.get(socket.data.room);
    if (!room || !room.match) return ack(cb, { ok: false, error: 'Матч не идёт' });
    freshRound(room);
    const p = room.players.get(socket.data.pid);
    if (p) { p.alive = true; p.hp = 100; p.last = null; p.lastHit = 0; }
    ack(cb, { ok: true });
    socket.emit('match:start', room.match);
  });

  socket.on('match:start', (data, cb) => {
    const room = rooms.get(socket.data.room);
    if (!room) return ack(cb, { ok: false, error: 'Вы не в комнате' });
    if (room.pub) return ack(cb, { ok: false, error: 'В общей комнате бой идёт всегда' });
    if (room.host !== socket.data.pid) return ack(cb, { ok: false, error: 'Начать матч может только хост' });
    if (room.players.size < 2) return ack(cb, { ok: false, error: 'Нужно минимум 2 игрока' });
    room.match = { seed: Number(data && data.seed) || 1, opts: (data && data.opts) || {}, t0: Date.now() };
    for (const p of room.players.values()) { p.alive = true; p.hp = 100; p.last = null; }
    ack(cb, { ok: true });
    io.to(room.code).emit('match:start', room.match);
  });

  socket.on('match:end', () => {
    const room = rooms.get(socket.data.room);
    if (room && !room.pub && room.host === socket.data.pid) room.match = null;
  });

  // Состояние игрока -> всем остальным. Устаревшие пакеты (seq) отбрасываются, поток ограничен по частоте.
  socket.on('player:state', data => {
    const room = rooms.get(socket.data.room);
    if (!room) return;
    const p = room.players.get(socket.data.pid);
    if (!p || p.sid !== socket.id) return;
    const now = Date.now();
    if (now - p.pkt.t > 1000) { p.pkt.t = now; p.pkt.n = 0; }
    if (++p.pkt.n > MAX_PKT_PER_SEC) return;
    const s = sanitizeState(data);
    if (!s) return;
    if (s.ep && s.ep !== p.ep) { p.ep = s.ep; p.seq = -1; }
    if (s.seq !== undefined) { if (s.seq <= p.seq) return; p.seq = s.seq; }
    // учёт здоровья: клиент может только уменьшать (урон от ботов/среды) или лечиться, если недавно не били
    if (s.alive && !p.alive) {                         // возрождение
      p.alive = true; p.hp = Math.max(1, Math.min(200, s.hp || 100));
      io.to(room.code).emit('player:respawn', { id: p.pid, x: s.x, y: s.y, z: s.z, yaw: s.yaw });
    } else if (!s.alive && p.alive) {                  // смерть, зафиксированная самим клиентом (бот, падение…)
      p.alive = false; p.hp = 0;
      io.to(room.code).emit('player:died', { id: p.pid, by: null, w: '' });
    } else if (p.alive && Number.isFinite(s.hp)) {
      if (s.hp < p.hp) p.hp = Math.max(1, s.hp);
      else if (now - (p.lastHit || 0) > 2000) p.hp = Math.min(200, s.hp);
    }
    if (p.alive) s.hp = p.hp; // отдаём авторитетное значение
    if (room.pub) s.team = p.team; else p.team = s.team;   // в общей комнате сторону назначает сервер (не больше 15 в команде)
    p.name = s.name;
    p.last = s;
    s.id = p.pid;
    if (room.pub) room.dirty.set(p.pid, s);          // общая комната: отправим пачкой по таймеру
    else socket.to(room.code).volatile.emit('player:state', s);
  });

  // Смена стороны между боями. В общей комнате — не больше 15 в команде.
  socket.on('room:team', (data, cb) => {
    const room = rooms.get(socket.data.room);
    const p = room && room.players.get(socket.data.pid);
    if (!p || p.sid !== socket.id) return ack(cb, { ok: false, error: 'Вы не в комнате' });
    const t = (data && data.team | 0) === 1 ? 1 : 0;
    if (t === p.team) return ack(cb, { ok: true, team: t });
    const now = Date.now();
    if (now - (p.teamAt || 0) < 400) return ack(cb, { ok: false, error: 'Слишком часто' });
    if (room.pub && teamCount(room, t) >= PUB_TEAM) return ack(cb, { ok: false, error: 'Команда ' + (t ? 'ВС РФ' : 'ЗСУ') + ' заполнена (' + PUB_TEAM + '/' + PUB_TEAM + ')' });
    p.team = t; p.teamAt = now;
    ack(cb, { ok: true, team: t });
    sendRoster(room);
  });

  // Заявка на попадание: стрелок сообщает, сервер проверяет и применяет урон.
  socket.on('hit', data => {
    const room = rooms.get(socket.data.room);
    if (!room || !data) return;
    const a = room.players.get(socket.data.pid);
    const v = room.players.get(cleanPid(data.target));
    if (!a || !v || a === v || a.sid !== socket.id) return;
    if (!a.alive || !v.alive || !a.last || !v.last) return;
    if (a.team === v.team) return;
    let dmg = Number(data.dmg); if (!Number.isFinite(dmg) || dmg <= 0) return;
    dmg = Math.min(MAX_DMG_PER_CLAIM, dmg);
    const dx = a.last.x - v.last.x, dy = a.last.y - v.last.y, dz = a.last.z - v.last.z;
    if (Math.sqrt(dx * dx + dy * dy + dz * dz) > MAX_RANGE) return;
    const now = Date.now();
    if (now - a.win.t > 1000) { a.win.t = now; a.win.dmg = 0; }
    a.win.dmg += dmg; if (a.win.dmg > MAX_DMG_PER_SEC) return;
    v.hp = Math.max(0, v.hp - dmg); v.lastHit = now;
    const w = String(data.w || '').slice(0, 24), hs = !!data.hs;
    const vs = io.sockets.sockets.get(v.sid);
    if (vs) vs.emit('hit:take', { from: a.pid, dmg, hp: v.hp, w, hs });
    io.to(room.code).emit('player:hp', { id: v.pid, hp: v.hp });
    if (v.hp <= 0) {
      v.alive = false;
      io.to(room.code).emit('player:died', { id: v.pid, by: a.pid, w, hs });
    }
  });


  /* ---------- общие боты: их считает один клиент (ведущий), остальные получают состояния ---------- */
  const ctxOf = () => {
    const room = rooms.get(socket.data.room);
    const p = room && room.players.get(socket.data.pid);
    return (room && p && p.sid === socket.id) ? { room, p } : null;
  };
  const toPlayer = (room, pid) => { const q = room.players.get(pid); return q && !q.offline ? io.sockets.sockets.get(q.sid) : null; };

  // Состояние всех ботов: только от ведущего, остальным — без изменений (поля очищены).
  socket.on('bots:state', data => {
    const c = ctxOf(); if (!c || !data || !Array.isArray(data.b)) return;
    const { room, p } = c; if (room.bh !== p.pid) return;
    const now = Date.now();
    if (now - p.bpk.t > 1000) { p.bpk.t = now; p.bpk.n = 0; }
    if (++p.bpk.n > 30) return;
    const b = [];
    for (const e of data.b.slice(0, 40)) {
      if (!Array.isArray(e)) continue;
      const id = cleanBid(e[0]); if (!id) continue;
      b.push([id, (e[1] | 0) === 1 ? 1 : 0, fnum(e[2], 1e5), fnum(e[3], 1e5), fnum(e[4], 1e5), fnum(e[5], 20), fnum(e[6], 20), fnum(e[7], 100), fnum(e[8], 100),
        fnum(e[9], 500), fnum(e[10], 255) | 0, typeof e[11] === 'string' ? e[11].slice(0, 24) : '', cleanName(e[12]), fnum(e[13], 9) | 0, fnum(e[14], 9) | 0]);
    }
    const d = [];
    if (Array.isArray(data.d)) for (const e of data.d.slice(0, 8)) {
      if (!Array.isArray(e)) continue;
      const id = cleanBid(e[0]); if (!id) continue;
      d.push([id, (e[1] | 0) === 1 ? 1 : 0, fnum(e[2], 1e5), fnum(e[3], 1e5), fnum(e[4], 1e5), fnum(e[5], 20), fnum(e[6], 20)]);
    }
    const v = [];
    if (Array.isArray(data.v)) for (const e of data.v.slice(0, 8)) {
      if (!Array.isArray(e)) continue;
      const id = cleanVid(e[0]); if (!id) continue;
      v.push([id, (e[1] | 0) === 1 ? 1 : 0, fnum(e[2], 1e5), fnum(e[3], 1e5), fnum(e[4], 1e5), fnum(e[5], 20), fnum(e[6], 20), fnum(e[7], 20), fnum(e[8], 20), fnum(e[9], 20), fnum(e[10], 2000), fnum(e[11], 255) | 0, fnum(e[12], 100)]);
    }
    room.botTs = now;
    const out = { ep: typeof data.ep === 'string' ? data.ep.slice(0, 12) : '', seq: Number(data.seq) | 0, ts: Number(data.ts) || 0, bg: room.bg | 0, b, d, v };
    socket.to(room.code).volatile.emit('bots:state', out);
  });

  // Ведущий пропал (вышел в меню, свернул игру): первый, кто заметил, забирает управление ботами.
  socket.on('bh:claim', (data, cb) => {
    const c = ctxOf(); if (!c) return ack(cb, { ok: false, error: 'Вы не в комнате' });
    const { room, p } = c;
    if (room.bh === p.pid) return ack(cb, { ok: true, bh: p.pid, bg: room.bg | 0 });
    const cur = room.players.get(room.bh), now = Date.now();
    if (cur && !cur.offline && now - (room.botTs || 0) < BH_STALE_MS) return ack(cb, { ok: false, error: 'Боты уже ведёт другой игрок' });
    setBh(room, p.pid); sendRoster(room);
    ack(cb, { ok: true, bh: p.pid, bg: room.bg | 0 });
  });

  // Игрок попал по боту: заявку получает только ведущий (у него настоящие боты).
  socket.on('bot:hit', data => {
    const c = ctxOf(); if (!c || !data) return;
    const { room, p: a } = c; if (!a.alive || !room.bh || room.bh === a.pid) return;
    const id = cleanBid(data.target); if (!id) return;
    let dmg = Number(data.dmg); if (!Number.isFinite(dmg) || dmg <= 0) return;
    dmg = Math.min(MAX_DMG_PER_CLAIM, dmg);
    const now = Date.now();
    if (now - a.win.t > 1000) { a.win.t = now; a.win.dmg = 0; }
    a.win.dmg += dmg; if (a.win.dmg > MAX_DMG_PER_SEC) return;
    const hs = toPlayer(room, room.bh); if (!hs) return;
    hs.emit('bot:hit', { from: a.pid, target: id, dmg, w: String(data.w || '').slice(0, 24), hs: !!data.hs, type: String(data.type || 'bullet').slice(0, 10) });
  });

  // Бот (ведущего) попал по игроку: сервер применяет урон так же, как при попадании игрока.
  socket.on('bot:pl', data => {
    const c = ctxOf(); if (!c || !data) return;
    const { room, p: h } = c; if (room.bh !== h.pid) return;
    const v = room.players.get(cleanPid(data.target)); const from = cleanBid(data.from);
    if (!v || v === h || !v.alive || v.offline || !from) return;
    if (v.team === ((data.bt | 0) === 1 ? 1 : 0)) return;
    let dmg = Number(data.dmg); if (!Number.isFinite(dmg) || dmg <= 0) return;
    dmg = Math.min(MAX_DMG_PER_CLAIM, dmg);
    const now = Date.now();
    if (now - h.bwin.t > 1000) { h.bwin.t = now; h.bwin.dmg = 0; }
    h.bwin.dmg += dmg; if (h.bwin.dmg > MAX_DMG_PER_SEC * 3) return;
    v.hp = Math.max(0, v.hp - dmg); v.lastHit = now;
    const w = String(data.w || '').slice(0, 24), hsh = !!data.hs;
    const vs = io.sockets.sockets.get(v.sid);
    if (vs) vs.emit('hit:take', { from, dmg, hp: v.hp, w, hs: hsh });
    io.to(room.code).emit('player:hp', { id: v.pid, hp: v.hp });
    if (v.hp <= 0) { v.alive = false; io.to(room.code).emit('player:died', { id: v.pid, by: from, w, hs: hsh }); }
  });

  // Бот убит (сообщает ведущий): остальные показывают смерть и засчитывают убийство.
  socket.on('bot:died', data => {
    const c = ctxOf(); if (!c || !data) return;
    const { room, p } = c; if (room.bh !== p.pid) return;
    const id = cleanBid(data.id); if (!id) return;
    socket.to(room.code).emit('bot:died', { id, by: cleanBy(data.by), w: String(data.w || '').slice(0, 24), hs: !!data.hs });
  });

  // Бросок гранаты/дыма/мины/ракеты-сигнальной: видят все. Боты бросают через ведущего.
  socket.on('g:throw', data => {
    const c = ctxOf(); if (!c || !data) return;
    const { room, p } = c;
    const by = cleanBy(data.by); if (!by) return;
    if (by !== p.pid && !(room.bh === p.pid && by[0] === 'b')) return;
    const now = Date.now();
    if (now - p.gpk.t > 1000) { p.gpk.t = now; p.gpk.n = 0; }
    if (++p.gpk.n > (room.bh === p.pid ? 30 : 8)) return;
    const k = String(data.k || ''); if (!['g', 'sm', 'm', 'f'].includes(k)) return;
    socket.to(room.code).emit('g:throw', { by, k, x: fnum(data.x, 1e5), y: fnum(data.y, 1e5), z: fnum(data.z, 1e5), vx: fnum(data.vx, 200), vy: fnum(data.vy, 200), vz: fnum(data.vz, 200) });
  });

  // Взрыв дрона (свой дрон игрока или дрон бота у ведущего): остальные показывают взрыв.
  socket.on('d:boom', data => {
    const c = ctxOf(); if (!c || !data) return;
    const { room, p } = c;
    const by = cleanBy(data.by); if (!by) return;
    if (by !== p.pid && !(room.bh === p.pid && by[0] === 'b')) return;
    const now = Date.now();
    if (now - p.gpk.t > 1000) { p.gpk.t = now; p.gpk.n = 0; }
    if (++p.gpk.n > (room.bh === p.pid ? 30 : 8)) return;
    socket.to(room.code).emit('d:boom', { by, x: fnum(data.x, 1e5), y: fnum(data.y, 1e5), z: fnum(data.z, 1e5), small: !!data.small });
  });


  // Попадание игрока по технике ведущего: заявку получает только ведущий.
  socket.on('veh:hit', data => {
    const c = ctxOf(); if (!c || !data) return;
    const { room, p: a } = c; if (!a.alive || !room.bh || room.bh === a.pid) return;
    const key = cleanVid(data.key); if (!key) return;
    let dmg = Number(data.dmg); if (!Number.isFinite(dmg) || dmg <= 0) return;
    dmg = Math.min(600, dmg);
    const now = Date.now(); a.vwin = a.vwin || { t: 0, dmg: 0 };
    if (now - a.vwin.t > 1000) { a.vwin.t = now; a.vwin.dmg = 0; }
    a.vwin.dmg += dmg; if (a.vwin.dmg > 2500) return;
    const hs = toPlayer(room, room.bh); if (!hs) return;
    hs.emit('veh:hit', { from: a.pid, key, dmg, type: String(data.type || 'bullet').slice(0, 10), kind: String(data.kind || '').slice(0, 12), part: String(data.part || 'hull').slice(0, 10), x: fnum(data.x, 1e5), y: fnum(data.y, 1e5), z: fnum(data.z, 1e5) });
  });
  // Техника ведущего уничтожена: остальные показывают взрыв и остов.
  socket.on('veh:died', data => {
    const c = ctxOf(); if (!c || !data) return;
    const { room, p } = c; if (room.bh !== p.pid) return;
    const key = cleanVid(data.key); if (!key) return;
    socket.to(room.code).emit('veh:died', { key, by: cleanBy(data.by) });
  });
  // Разрушения мира (реквизит и стены): видят все. Повторное применение на клиентах безвредно.
  socket.on('w:evt', data => {
    const c = ctxOf(); if (!c || !data) return;
    const { room, p } = c;
    const now = Date.now(); p.wpk = p.wpk || { t: 0, n: 0 };
    if (now - p.wpk.t > 1000) { p.wpk.t = now; p.wpk.n = 0; }
    if (++p.wpk.n > 20) return;
    if (data.k === 'p') socket.to(room.code).emit('w:evt', { k: 'p', n: String(data.n || '').slice(0, 32), x: fnum(data.x, 1e5), z: fnum(data.z, 1e5) });
    else if (data.k === 'b') socket.to(room.code).emit('w:evt', { k: 'b', x: fnum(data.x, 1e5), y: fnum(data.y, 1e5), z: fnum(data.z, 1e5), r: fnum(data.r, 30), dx: fnum(data.dx, 2), dz: fnum(data.dz, 2), t: String(data.t || '').slice(0, 12) });
  });

  socket.on('room:leave', () => leave(socket, 'left'));
  socket.on('disconnect', () => goOffline(socket));
});

setInterval(() => {
  for (const room of rooms.values()) {
    if (!room.pub || !room.dirty.size) continue;
    const arr = [...room.dirty.values()]; room.dirty.clear();
    io.to(room.code).volatile.emit('player:states', arr);
  }
}, PUB_TICK_MS);

httpServer.listen(PORT, () => console.log('SKAUTY server v7 listening on :' + PORT));
