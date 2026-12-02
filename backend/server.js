const express = require('express');
const http = require('http');
const { Server } = require('socket.io');

const app = express();
app.disable('x-powered-by');
app.use(express.json({ limit: '16kb' }));

const server = http.createServer(app);
const allowedOrigins = (process.env.CLIENT_ORIGIN || '')
  .split(',')
  .map(value => value.trim())
  .filter(Boolean);

const io = new Server(server, {
  cors: {
    origin: allowedOrigins.length ? allowedOrigins : true,
    methods: ['GET', 'POST']
  },
  transports: ['websocket', 'polling'],
  pingInterval: 25000,
  pingTimeout: 20000,
  maxHttpBufferSize: 1e5
});

const PORT = Number(process.env.PORT || 10000);
const rooms = new Map();
const ROOM_TTL_MS = 30 * 60 * 1000;
const allowedGameMessages = new Set([
  'hello', 'welcome', 'start_game', 'move', 'emote',
  'yuzu', 'victory', 'setup_level'
]);

app.get('/', (_req, res) => {
  res.status(200).send('CapyCouple multiplayer server is running.');
});
app.get('/health', (_req, res) => {
  res.status(200).json({
    ok: true,
    service: 'capycouple-v16',
    sockets: io.engine.clientsCount,
    rooms: rooms.size,
    uptime: Math.round(process.uptime())
  });
});

function cleanRoomCode(value) {
  return String(value || '').toUpperCase().replace(/[^A-Z0-9]/g, '').slice(0, 5);
}
function cleanName(value, fallback) {
  const name = String(value || '').trim().replace(/[<>]/g, '').slice(0, 18);
  return name || fallback;
}
function reply(ack, payload) {
  if (typeof ack === 'function') ack(payload);
}
function removeSocketFromRoom(socket, reason = 'left') {
  const roomCode = socket.data.roomCode;
  const role = socket.data.role;
  if (!roomCode || !role) return;
  const room = rooms.get(roomCode);
  if (!room) {
    socket.data.roomCode = null;
    socket.data.role = null;
    return;
  }
  if (role === 'host') {
    io.to(room.channel).emit('room:closed', { reason });
    io.in(room.channel).socketsLeave(room.channel);
    rooms.delete(roomCode);
  } else if (role === 'guest' && room.guestId === socket.id) {
    room.guestId = null;
    room.guestName = null;
    room.updatedAt = Date.now();
    io.to(room.hostId).emit('room:peer-left', { reason });
  }
  socket.data.roomCode = null;
  socket.data.role = null;
  socket.leave(room.channel);
}

io.on('connection', socket => {
  socket.data.roomCode = null;
  socket.data.role = null;

  socket.on('room:create', (payload = {}, ack) => {
    if (socket.data.roomCode) removeSocketFromRoom(socket);
    const code = cleanRoomCode(payload.code);
    if (code.length !== 5) return reply(ack, { ok: false, error: 'Kode room harus 5 karakter.' });
    if (rooms.has(code)) return reply(ack, { ok: false, error: 'Kode room sudah dipakai. Buat ulang.' });

    const channel = `room:${code}`;
    const room = {
      code,
      channel,
      hostId: socket.id,
      hostName: cleanName(payload.name, 'Capy Cokelat'),
      guestId: null,
      guestName: null,
      createdAt: Date.now(),
      updatedAt: Date.now()
    };
    rooms.set(code, room);
    socket.join(channel);
    socket.data.roomCode = code;
    socket.data.role = 'host';
    reply(ack, { ok: true, code, role: 'host', hostName: room.hostName });
  });

  socket.on('room:join', (payload = {}, ack) => {
    if (socket.data.roomCode) removeSocketFromRoom(socket);
    const code = cleanRoomCode(payload.code);
    const room = rooms.get(code);
    if (!room) return reply(ack, { ok: false, error: 'Room tidak ditemukan atau Host belum membuat room.' });
    if (room.guestId) return reply(ack, { ok: false, error: 'Room sudah penuh.' });
    if (room.hostId === socket.id) return reply(ack, { ok: false, error: 'Host tidak bisa bergabung ke room sendiri.' });

    room.guestId = socket.id;
    room.guestName = cleanName(payload.name, 'Capy Pink');
    room.updatedAt = Date.now();
    socket.join(room.channel);
    socket.data.roomCode = code;
    socket.data.role = 'guest';
    io.to(room.hostId).emit('room:peer-joined', { name: room.guestName });
    reply(ack, { ok: true, code, role: 'guest', hostName: room.hostName });
  });

  socket.on('game:relay', (payload, ack) => {
    const code = socket.data.roomCode;
    const role = socket.data.role;
    const room = code && rooms.get(code);
    if (!room || !role) return reply(ack, { ok: false, error: 'Socket belum berada di room.' });
    if (!payload || typeof payload !== 'object' || !allowedGameMessages.has(payload.type)) {
      return reply(ack, { ok: false, error: 'Pesan game tidak valid.' });
    }
    if (role === 'host' && room.hostId === socket.id && room.guestId) {
      io.to(room.guestId).emit('game:message', payload);
    } else if (role === 'guest' && room.guestId === socket.id) {
      io.to(room.hostId).emit('game:message', payload);
    } else {
      return reply(ack, { ok: false, error: 'Peran pemain tidak cocok.' });
    }
    room.updatedAt = Date.now();
    reply(ack, { ok: true });
  });

  socket.on('room:leave', () => removeSocketFromRoom(socket, 'left'));
  socket.on('disconnect', reason => removeSocketFromRoom(socket, reason));
});

const cleanupTimer = setInterval(() => {
  const now = Date.now();
  for (const [code, room] of rooms.entries()) {
    if (!room.guestId && now - room.updatedAt > ROOM_TTL_MS) {
      rooms.delete(code);
    }
  }
}, 60 * 1000);
cleanupTimer.unref();

server.listen(PORT, '0.0.0.0', () => {
  console.log(`CapyCouple v16 server listening on 0.0.0.0:${PORT}`);
});

function shutdown() {
  clearInterval(cleanupTimer);
  io.close(() => server.close(() => process.exit(0)));
  setTimeout(() => process.exit(0), 5000).unref();
}
process.on('SIGTERM', shutdown);
process.on('SIGINT', shutdown);
