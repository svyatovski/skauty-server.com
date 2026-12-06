
'use strict';

const http = require('http');
const { Server } = require('socket.io');

const PORT = process.env.PORT || 3000;
const MAX_PLAYERS = 12;
const rooms = new Map();

const httpServer = http.createServer((req, res) => {
  if (req.url === '/' || req.url === '/health') {
    res.writeHead(200, {
      'Content-Type': 'application/json; charset=utf-8',
      'Access-Control-Allow-Origin': '*'
    });
    return res.end(JSON.stringify({
      ok: true,
      server: 'SKAUTY',
      rooms: rooms.size
    }));
  }
  res.writeHead(404);
  res.end();
});

const io = new Server(httpServer, {
  cors: { origin: '*', methods: ['GET', 'POST'] },
  transports: ['websocket', 'polling'],
  pingInterval: 15000,
  pingTimeout: 30000,
  maxHttpBufferSize: 1e6
});

const cleanName = n =>
  String(n == null ? 'Игрок' : n)
    .replace(/[<>]/g, '')
    .trim()
    .slice(0, 14) || 'Игрок';

const ack = (cb, data) => {
  if (typeof cb === 'function') cb(data);
};

function newCode() {
  for (let i = 0; i < 200; i++) {
    const c = String(10000 + Math.floor(Math.random() * 90000));
    if (!rooms.has(c)) return c;
  }
  return null;
}

function roster(room) {
  return {
    host: room.host,
    players: [...room.players.values()].map(p => ({
      id: p.id,
      name: p.name
    }))
  };
}

function sendRoster(room) {
  io.to(room.code).emit('room:roster', roster(room));
}

function sendSnapshot(socket, room) {
  const states = [];

  for (const [id, state] of room.states) {
    if (id !== socket.id) states.push(state);
  }

  socket.emit('player:state:snapshot', {
    serverTime: Date.now(),
    states
  });
}

function leave(socket) {
  const code = socket.data.room;
  if (!code) return;

  socket.data.room = null;
  socket.leave(code);

  const room = rooms.get(code);
  if (!room) return;

  room.players.delete(socket.id);
  room.states.delete(socket.id);

  io.to(code).emit('player:left', { id: socket.id });

  if (room.players.size === 0) {
    rooms.delete(code);
    return;
  }

  if (room.host === socket.id) {
    room.host = room.players.keys().next().value;
  }

  sendRoster(room);
}

const NUM = [
  'x', 'y', 'z', 'yaw', 'pitch',
  'vx', 'vy', 'vz', 'hp', 'lean'
];

function sanitizeState(d) {
  if (!d || typeof d !== 'object') return null;

  const o = {};

  for (const k of NUM) {
    const v = Number(d[k]);
    if (Number.isFinite(v)) {
      o[k] = Math.max(-100000, Math.min(100000, v));
    }
  }

  o.team = (d.team | 0) === 1 ? 1 : 0;
  o.stance = Math.max(0, Math.min(2, d.stance | 0));
  o.alive = d.alive !== false;
  o.aim = !!d.aim;
  o.fire = !!d.fire;
  o.run = !!d.run;
  o.name = cleanName(d.name);

  if (typeof d.w === 'string') {
    o.w = d.w.slice(0, 24);
  }

  return o;
}

io.on('connection', socket => {
  socket.data.room = null;
  socket.data.sequence = 0;
  socket.data.lastStateAt = 0;

  socket.on('room:create', (data, cb) => {
    leave(socket);

    const code = newCode();
    if (!code) {
      return ack(cb, {
        ok: false,
        error: 'Нет свободных комнат'
      });
    }

    const room = {
      code,
      host: socket.id,
      players: new Map(),
      states: new Map(),
      match: null
    };

    room.players.set(socket.id, {
      id: socket.id,
      name: cleanName(data && data.name)
    });

    rooms.set(code, room);
    socket.join(code);
    socket.data.room = code;

    ack(cb, Object.assign({ ok: true, code }, roster(room)));
    sendRoster(room);
  });

  socket.on('room:join', (data, cb) => {
    const code = String((data && data.code) || '')
      .replace(/\D/g, '').slice(0, 5);

    const room = rooms.get(code);

    if (!room) {
      return ack(cb, {
        ok: false,
        error: 'Комната не найдена'
      });
    }

    if (
      room.players.size >= MAX_PLAYERS &&
      !room.players.has(socket.id)
    ) {
      return ack(cb, {
        ok: false,
        error: 'Комната заполнена'
      });
    }

    if (socket.data.room && socket.data.room !== code) {
      leave(socket);
    }

    room.players.set(socket.id, {
      id: socket.id,
      name: cleanName(data && data.name)
    });

    socket.join(code);
    socket.data.room = code;

    ack(cb, Object.assign({ ok: true, code }, roster(room)));

    sendRoster(room);
    sendSnapshot(socket, room);

    if (room.match) {
      socket.emit('match:start', room.match);
    }
  });

  socket.on('match:start', (data, cb) => {
    const room = rooms.get(socket.data.room);

    if (!room) {
      return ack(cb, {
        ok: false,
        error: 'Вы не в комнате'
      });
    }

    if (room.host !== socket.id) {
      return ack(cb, {
        ok: false,
        error: 'Начать матч может только хост'
      });
    }

    if (room.players.size < 2) {
      return ack(cb, {
        ok: false,
        error: 'Нужно минимум 2 игрока'
      });
    }

    room.match = {
      seed: Number(data && data.seed) || 1,
      opts: (data && data.opts) || {}
    };

    room.states.clear();

    ack(cb, { ok: true });
    io.to(room.code).emit('match:start', room.match);
  });

  socket.on('match:end', () => {
    const room = rooms.get(socket.data.room);

    if (room && room.host === socket.id) {
      room.match = null;
      room.states.clear();
      io.to(room.code).emit('match:end');
    }
  });

  socket.on('player:state', data => {
    const code = socket.data.room;
    if (!code) return;

    const room = rooms.get(code);
    if (!room || !room.players.has(socket.id)) return;

    // Ограничение частоты пакетов: не более 40 в секунду.
    const now = Date.now();

    if (now - socket.data.lastStateAt < 20) return;
    socket.data.lastStateAt = now;

    const state = sanitizeState(data);
    if (!state) return;

    state.id = socket.id;
    state.seq = ++socket.data.sequence;
    state.serverTime = now;

    // Сохраняем последнее состояние для новых участников.
    room.states.set(socket.id, state);

    // Передаём актуальное состояние остальным игрокам.
    socket.to(code).emit('player:state', state);
  });

  socket.on('room:leave', () => leave(socket));
  socket.on('disconnect', () => leave(socket));
});

httpServer.listen(PORT, () => {
  console.log('SKAUTY server listening on :' + PORT);
});
