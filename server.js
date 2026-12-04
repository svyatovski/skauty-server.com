
const express = require('express');
const http = require('http');
const { Server } = require('socket.io');
const crypto = require('crypto');

const app = express();
const server = http.createServer(app);
const io = new Server(server, {
  cors: { origin: '*' }
});

const PORT = process.env.PORT || 3000;
const rooms = new Map();

app.get('/', (req, res) => {
  res.json({
    name: 'SKAUTY 4.0',
    status: 'online',
    maxPlayers: 12
  });
});

function makeCode() {
  let code;
  do {
    code = String(10000 + crypto.randomInt(0, 90000));
  } while (rooms.has(code));
  return code;
}

function roster(room) {
  return [...room.players.entries()].map(([id, p]) => ({
    id,
    name: p.name,
    host: id === room.host
  }));
}

io.on('connection', socket => {
  socket.on('room:create', (data, ack) => {
    const code = makeCode();
    const room = {
      host: socket.id,
      players: new Map([[socket.id, {
        name: String(data?.name || 'Игрок').slice(0, 14)
      }]]),
      bots: [],
      match: null
    };

    rooms.set(code, room);
    socket.join(code);
    socket.data.room = code;

    ack?.({ ok: true, code, players: roster(room) });
    io.to(code).emit('room:roster', roster(room));
  });

  socket.on('room:join', (data, ack) => {
    const code = String(data?.code || '').replace(/\D/g, '');
    const room = rooms.get(code);

    if (!room) return ack?.({ ok: false, error: 'Комната не найдена' });
    if (room.players.size >= 12) return ack?.({ ok: false, error: 'Комната заполнена' });

    room.players.set(socket.id, {
      name: String(data?.name || 'Игрок').slice(0, 14)
    });

    socket.join(code);
    socket.data.room = code;

    ack?.({ ok: true, code, players: roster(room) });
    io.to(code).emit('room:roster', roster(room));
  });

  socket.on('match:start', (data, ack) => {
    const room = rooms.get(socket.data.room);

    if (!room || room.host !== socket.id) {
      return ack?.({ ok: false, error: 'Только создатель может начать матч' });
    }

    room.match = {
      seed: data?.seed || Date.now(),
      opts: data?.opts || {}
    };

    io.to(socket.data.room).emit('match:start', room.match);
    ack?.({ ok: true });
  });

  socket.on('player:state', state => {
    const code = socket.data.room;
    if (!code || !rooms.has(code)) return;
    socket.to(code).volatile.emit('player:state', {
      id: socket.id,
      ...state
    });
  });

  socket.on('bots:state', bots => {
    const code = socket.data.room;
    const room = rooms.get(code);
    if (!room || room.host !== socket.id) return;

    room.bots = Array.isArray(bots) ? bots.slice(0, 32) : [];
    socket.to(code).volatile.emit('bots:state', room.bots);
  });

  function leave() {
    const code = socket.data.room;
    const room = rooms.get(code);
    if (!room) return;

    room.players.delete(socket.id);
    socket.leave(code);
    socket.data.room = null;

    if (room.host === socket.id) {
      io.to(code).emit('room:error', {
        message: 'Создатель комнаты вышел'
      });
      rooms.delete(code);
    } else {
      io.to(code).emit('room:roster', roster(room));
      if (room.players.size === 0) rooms.delete(code);
    }
  }

  socket.on('room:leave', leave);
  socket.on('disconnect', leave);
});

server.listen(PORT, '0.0.0.0', () => {
  console.log('SKAUTY server started on ' + PORT);
});
