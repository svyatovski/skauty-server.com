'use strict';
// Сервер комнат для игры «СКАУТЫ». Только ретрансляция: игра считается на клиентах.
const http = require('http');
const { Server } = require('socket.io');

const PORT = process.env.PORT || 3000;
const MAX_PLAYERS = 12;
const rooms = new Map(); // code -> { code, host, players: Map(id -> {id,name}), match }

const httpServer = http.createServer((req, res) => {
  if (req.url === '/' || req.url === '/health') {
    res.writeHead(200, { 'Content-Type': 'text/plain; charset=utf-8', 'Access-Control-Allow-Origin': '*' });
    res.end('SKAUTY server OK. Rooms: ' + rooms.size);
  } else { res.writeHead(404); res.end(); }
});

const io = new Server(httpServer, {
  cors: { origin: '*', methods: ['GET', 'POST'] },
  transports: ['websocket', 'polling'],
  pingInterval: 20000,
  pingTimeout: 40000,
  maxHttpBufferSize: 1e6,
});

const cleanName = n => String(n == null ? 'Игрок' : n).replace(/[<>]/g, '').trim().slice(0, 14) || 'Игрок';
const ack = (cb, data) => { if (typeof cb === 'function') cb(data); };

function newCode() {
  for (let i = 0; i < 200; i++) {
    const c = String(10000 + Math.floor(Math.random() * 90000));
    if (!rooms.has(c)) return c;
  }
  return null;
}
function roster(room) {
  return { host: room.host, players: [...room.players.values()].map(p => ({ id: p.id, name: p.name })) };
}
function sendRoster(room) {
  const r = roster(room);
  io.to(room.code).emit('room:roster', r);
}
function leave(socket) {
  const code = socket.data.room;
  if (!code) return;
  socket.data.room = null;
  socket.leave(code);
  const room = rooms.get(code);
  if (!room) return;
  room.players.delete(socket.id);
  io.to(code).emit('player:left', { id: socket.id });
  if (room.players.size === 0) { rooms.delete(code); return; }
  if (room.host === socket.id) room.host = room.players.keys().next().value; // хост ушёл — передаём следующему
  sendRoster(room);
}

// Разрешены только известные поля, числа ограничены, чтобы мусор не ломал клиентов.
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
  o.aim = !!d.aim; o.fire = !!d.fire; o.run = !!d.run;
  o.name = cleanName(d.name);
  if (typeof d.w === 'string') o.w = d.w.slice(0, 24);
  return o;
}

io.on('connection', socket => {
  socket.data.room = null;

  socket.on('room:create', (data, cb) => {
    leave(socket);
    const code = newCode();
    if (!code) return ack(cb, { ok: false, error: 'Нет свободных комнат' });
    const room = { code, host: socket.id, players: new Map(), match: null };
    room.players.set(socket.id, { id: socket.id, name: cleanName(data && data.name) });
    rooms.set(code, room);
    socket.join(code); socket.data.room = code;
    ack(cb, Object.assign({ ok: true, code }, roster(room)));
    sendRoster(room);
  });

  socket.on('room:join', (data, cb) => {
    const code = String((data && data.code) || '').replace(/\D/g, '').slice(0, 5);
    const room = rooms.get(code);
    if (!room) return ack(cb, { ok: false, error: 'Комната не найдена' });
    if (room.players.size >= MAX_PLAYERS && !room.players.has(socket.id)) return ack(cb, { ok: false, error: 'Комната заполнена (' + MAX_PLAYERS + '/' + MAX_PLAYERS + ')' });
    if (socket.data.room && socket.data.room !== code) leave(socket);
    room.players.set(socket.id, { id: socket.id, name: cleanName(data && data.name) });
    socket.join(code); socket.data.room = code;
    ack(cb, Object.assign({ ok: true, code }, roster(room)));
    sendRoster(room);
    if (room.match) socket.emit('match:start', room.match); // матч уже идёт — подключаем к нему
  });

  socket.on('match:start', (data, cb) => {
    const room = rooms.get(socket.data.room);
    if (!room) return ack(cb, { ok: false, error: 'Вы не в комнате' });
    if (room.host !== socket.id) return ack(cb, { ok: false, error: 'Начать матч может только хост' });
    if (room.players.size < 2) return ack(cb, { ok: false, error: 'Нужно минимум 2 игрока' });
    room.match = { seed: Number(data && data.seed) || 1, opts: (data && data.opts) || {} };
    ack(cb, { ok: true });
    io.to(room.code).emit('match:start', room.match); // всем, включая хоста
  });

  socket.on('match:end', () => {
    const room = rooms.get(socket.data.room);
    if (room && room.host === socket.id) room.match = null;
  });

  // Основной поток: позиция/состояние игрока -> всем остальным в комнате, с id отправителя.
  socket.on('player:state', data => {
    const code = socket.data.room;
    if (!code) return;
    const s = sanitizeState(data);
    if (!s) return;
    s.id = socket.id;
    socket.to(code).volatile.emit('player:state', s);
  });

  socket.on('room:leave', () => leave(socket));
  socket.on('disconnect', () => leave(socket));
});

httpServer.listen(PORT, () => console.log('SKAUTY server listening on :' + PORT));
