
'use strict';

// Сервер комнат «СКАУТЫ» v2
const http = require('http');
const { Server } = require('socket.io');

const PORT = process.env.PORT || 3000;
const MAX_PLAYERS = 12;
const GRACE_MS = 30000;
const MAX_PKT_PER_SEC = 45;
const MAX_DMG_PER_CLAIM = 220;
const MAX_DMG_PER_SEC = 700;
const MAX_RANGE = 900;

const rooms = new Map();

// HTTP: проверка работы сервера
const httpServer = http.createServer((req, res) => {
  const path = new URL(req.url, 'http://localhost').pathname;

  if (path === '/' || path === '/health') {
    res.writeHead(200, {
      'Content-Type': 'text/plain; charset=utf-8',
      'Access-Control-Allow-Origin': '*'
    });
    res.end('SKAUTY server OK v2. Rooms: ' + rooms.size);
  } else {
    res.writeHead(404);
    res.end('Not Found');
  }
});

const io = new Server(httpServer, {
  cors: { origin: '*', methods: ['GET', 'POST'] },
  transports: ['websocket', 'polling'],
  pingInterval: 10000,
  pingTimeout: 25000,
  maxHttpBufferSize: 1e6
});

const cleanName = n =>
  String(n == null ? 'Игрок' : n)
    .replace(/[<>]/g, '')
    .trim()
    .slice(0, 14) || 'Игрок';

const cleanPid = p =>
  String(p == null ? '' : p)
    .replace(/[^a-zA-Z0-9_-]/g, '')
    .slice(0, 24);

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

function rosterOf(room) {
  return {
    host: room.host,
    players: [...room.players.values()].map(p => ({
      id: p.pid,
      name: p.name,
      team: p.team,
      offline: !!p.offline
    }))
  };
}

function sendRoster(room) {
  io.to(room.code).emit('room:roster', rosterOf(room));
}

function snapshotOf(room, exceptPid) {
  const out = [];

  for (const p of room.players.values()) {
    if (p.pid !== exceptPid && p.last) {
      out.push(Object.assign({
        id: p.pid,
        hp: p.hp,
        alive: p.alive
      }, p.last));
    }
  }

  return out;
}

function pickHost(room) {
  for (const p of room.players.values()) {
    if (!p.offline) return p.pid;
  }

  return room.players.size
    ? room.players.keys().next().value
    : null;
}

function removePlayer(room, pid, reason) {
  const p = room.players.get(pid);
  if (!p) return;

  if (p.timer) clearTimeout(p.timer);

  room.players.delete(pid);

  io.to(room.code).emit('player:left', {
    id: pid,
    reason: reason || 'left'
  });

  if (room.players.size === 0) {
    rooms.delete(room.code);
    return;
  }

  if (room.host === pid) {
    room.host = pickHost(room);
  }

  sendRoster(room);
}

function leave(socket, reason) {
  const code = socket.data.room;
  const pid = socket.data.pid;

  socket.data.room = null;

  if (!code) return;

  socket.leave(code);

  const room = rooms.get(code);
  if (!room) return;

  const p = room.players.get(pid);

  if (p && p.sid === socket.id) {
    removePlayer(room, pid, reason);
  }
}

function goOffline(socket) {
  const code = socket.data.room;
  const pid = socket.data.pid;

  if (!code) return;

  const room = rooms.get(code);
  if (!room) return;

  const p = room.players.get(pid);

  if (!p || p.sid !== socket.id) return;

  p.offline = true;

  io.to(code).emit('player:offline', { id: pid });

  if (room.host === pid) {
    const h = pickHost(room);
    if (h && h !== pid) room.host = h;
  }

  sendRoster(room);

  p.timer = setTimeout(() => {
    removePlayer(room, pid, 'timeout');
  }, GRACE_MS);
}

// Проверка состояния игрока
const NUM = [
  'x', 'y', 'z',
  'yaw', 'pitch',
  'vx', 'vy', 'vz',
  'hp', 'lean'
];

function sanitizeState(d) {
  if (!d || typeof d !== 'object') return null;

  const o = {};

  for (const k of NUM) {
    const v = Number(d[k]);

    if (Number.isFinite(v)) {
      o[k] = Math.max(-1e5, Math.min(1e5, v));
    }
  }

  o.team = (d.team | 0) === 1 ? 1 : 0;
  o.stance = Math.max(0, Math.min(2, d.stance | 0));
  o.alive = d.alive !== false;

  o.aim = !!d.aim;
  o.fire = !!d.fire;
  o.run = !!d.run;
  o.rl = !!d.rl;

  o.name = cleanName(d.name);

  if (typeof d.w === 'string') {
    o.w = d.w.slice(0, 24);
  }

  const seq = Number(d.seq);
  if (Number.isFinite(seq)) o.seq = seq | 0;

  const ts = Number(d.ts);
  if (Number.isFinite(ts)) o.ts = ts;

  if (typeof d.ep === 'string') {
    o.ep = d.ep.slice(0, 12);
  }

  return o;
}

function joinRoom(socket, room, pid, name, team, cb) {
  let p = room.players.get(pid);

  if (p) {
    if (p.timer) {
      clearTimeout(p.timer);
      p.timer = null;
    }

    if (p.sid && p.sid !== socket.id) {
      const old = io.sockets.sockets.get(p.sid);

      if (old) {
        old.data.room = null;
        old.leave(room.code);
        old.emit('room:kicked', {
          reason: 'Вход с другого устройства'
        });
      }
    }

    p.sid = socket.id;
    p.offline = false;
    p.name = name;
  } else {
    if (room.players.size >= MAX_PLAYERS) {
      return ack(cb, {
        ok: false,
        error: 'Комната заполнена (' +
          MAX_PLAYERS + '/' + MAX_PLAYERS + ')'
      });
    }

    p = {
      pid,
      sid: socket.id,
      name,
      team,
      alive: true,
      hp: 100,
      last: null,
      seq: -1,
      ep: '',
      offline: false,
      timer: null,
      win: { t: 0, dmg: 0 },
      pkt: { t: 0, n: 0 }
    };

    room.players.set(pid, p);
  }

  socket.join(room.code);

  socket.data.room = room.code;
  socket.data.pid = pid;

  ack(cb, Object.assign({
    ok: true,
    code: room.code,
    pid,
    match: room.match,
    snapshot: snapshotOf(room, pid)
  }, rosterOf(room)));

  sendRoster(room);

  if (room.match) {
    socket.emit('match:start', room.match);
  }
}

io.on('connection', socket => {
  socket.data.room = null;
  socket.data.pid = '';

  socket.on('net:ping', (t, cb) => {
    ack(cb, { t, st: Date.now() });
  });

  // Создание комнаты
  socket.on('room:create', (data, cb) => {
    leave(socket, 'left');

    const pid = cleanPid(data && data.pid) || socket.id;
    const code = newCode();

    if (!code) {
      return ack(cb, {
        ok: false,
        error: 'Нет свободных комнат'
      });
    }

    const room = {
      code,
      host: pid,
      players: new Map(),
      match: null
    };

    rooms.set(code, room);

    joinRoom(
      socket,
      room,
      pid,
      cleanName(data && data.name),
      (data && data.team | 0) === 1 ? 1 : 0,
      cb
    );
  });

  // Вход в комнату
  socket.on('room:join', (data, cb) => {
    const code = String((data && data.code) || '')
      .replace(/\D/g, '')
      .slice(0, 5);

    const room = rooms.get(code);

    if (!room) {
      return ack(cb, {
        ok: false,
        error: 'Комната не найдена'
      });
    }

    const pid = cleanPid(data && data.pid) || socket.id;

    if (socket.data.room && socket.data.room !== code) {
      leave(socket, 'left');
    }

    joinRoom(
      socket,
      room,
      pid,
      cleanName(data && data.name),
      (data && data.team | 0) === 1 ? 1 : 0,
      cb
    );
  });

  // Начало матча
  socket.on('match:start', (data, cb) => {
    const room = rooms.get(socket.data.room);

    if (!room) {
      return ack(cb, {
        ok: false,
        error: 'Вы не в комнате'
      });
    }

    if (room.host !== socket.data.pid) {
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

    for (const p of room.players.values()) {
      p.alive = true;
      p.hp = 100;
      p.last = null;
    }

    ack(cb, { ok: true });

    io.to(room.code).emit('match:start', room.match);
  });

  // Завершение матча
  socket.on('match:end', () => {
    const room = rooms.get(socket.data.room);

    if (room && room.host === socket.data.pid) {
      room.match = null;
    }
  });

  // Синхронизация состояния игрока
  socket.on('player:state', data => {
    const room = rooms.get(socket.data.room);
    if (!room) return;

    const p = room.players.get(socket.data.pid);

    if (!p || p.sid !== socket.id) return;

    const now = Date.now();

    if (now - p.pkt.t > 1000) {
      p.pkt.t = now;
      p.pkt.n = 0;
    }

    if (++p.pkt.n > MAX_PKT_PER_SEC) return;

    const s = sanitizeState(data);
    if (!s) return;

    if (s.ep && s.ep !== p.ep) {
      p.ep = s.ep;
      p.seq = -1;
    }

    if (s.seq !== undefined) {
      if (s.seq <= p.seq) return;
      p.seq = s.seq;
    }

    // Учёт здоровья
    if (s.alive && !p.alive) {
      p.alive = true;
      p.hp = Math.max(1, Math.min(200, s.hp || 100));

      io.to(room.code).emit('player:respawn', {
        id: p.pid,
        x: s.x,
        y: s.y,
        z: s.z,
        yaw: s.yaw
      });
    } else if (!s.alive && p.alive) {
      p.alive = false;
      p.hp = 0;

      io.to(room.code).emit('player:died', {
        id: p.pid,
        by: null,
        w: ''
      });
    } else if (p.alive && Number.isFinite(s.hp)) {
      if (s.hp < p.hp) {
        p.hp = Math.max(1, s.hp);
      } else if (now - (p.lastHit || 0) > 2000) {
        p.hp = Math.min(200, s.hp);
      }
    }

    if (p.alive) s.hp = p.hp;

    p.team = s.team;
    p.name = s.name;
    p.last = s;

    s.id = p.pid;

    socket.to(room.code).volatile.emit('player:state', s);
  });

  // Обработка попадания
  socket.on('hit', data => {
    const room = rooms.get(socket.data.room);

    if (!room || !data) return;

    const a = room.players.get(socket.data.pid);
    const v = room.players.get(cleanPid(data.target));

    if (!a || !v || a === v || a.sid !== socket.id) return;
    if (!a.alive || !v.alive || !a.last || !v.last) return;
    if (a.team === v.team) return;

    let dmg = Number(data.dmg);

    if (!Number.isFinite(dmg) || dmg <= 0) return;

    dmg = Math.min(MAX_DMG_PER_CLAIM, dmg);

    const dx = a.last.x - v.last.x;
    const dy = a.last.y - v.last.y;
    const dz = a.last.z - v.last.z;

    if (Math.sqrt(dx * dx + dy * dy + dz * dz) > MAX_RANGE) {
      return;
    }

    const now = Date.now();

    if (now - a.win.t > 1000) {
      a.win.t = now;
      a.win.dmg = 0;
    }

    a.win.dmg += dmg;

    if (a.win.dmg > MAX_DMG_PER_SEC) return;

    v.hp = Math.max(0, v.hp - dmg);
    v.lastHit = now;

    const w = String(data.w || '').slice(0, 24);
    const hs = !!data.hs;

    const vs = io.sockets.sockets.get(v.sid);

    if (vs) {
      vs.emit('hit:take', {
        from: a.pid,
        dmg,
        hp: v.hp,
        w,
        hs
      });
    }

    io.to(room.code).emit('player:hp', {
      id: v.pid,
      hp: v.hp
    });

    if (v.hp <= 0) {
      v.alive = false;

      io.to(room.code).emit('player:died', {
        id: v.pid,
        by: a.pid,
        w,
        hs
      });
    }
  });

  // Выход из комнаты
  socket.on('room:leave', () => {
    leave(socket, 'left');
  });

  // Отключение игрока
  socket.on('disconnect', () => {
    goOffline(socket);
  });
});

httpServer.listen(PORT, () => {
  console.log('SKAUTY server v2 listening on :' + PORT);
});
