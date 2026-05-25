const express = require('express');
const http = require('http');
const path = require('path');
const { Server } = require('socket.io');

const app = express();
const server = http.createServer(app);
const io = new Server(server, {
  cors: {
    origin: '*',
    methods: ['GET', 'POST']
  }
});

app.use(express.static(path.join(__dirname, 'public')));

const rooms = new Map();

function getRoomInfo(roomId) {
  const room = rooms.get(roomId);
  if (!room) return null;
  return {
    roomId,
    users: Array.from(room.users.entries()).map(([id, name]) => ({ id, name }))
  };
}

function broadcastRoomInfo(roomId) {
  const info = getRoomInfo(roomId);
  if (info) {
    io.to(roomId).emit('room:info', info);
  }
}

io.on('connection', (socket) => {
  let currentRoom = null;
  let currentName = null;

  socket.on('room:join', ({ roomId, name }) => {
    if (!roomId || !name) {
      socket.emit('error', { message: '房间号和昵称不能为空' });
      return;
    }

    if (!rooms.has(roomId)) {
      rooms.set(roomId, { users: new Map() });
    }

    const room = rooms.get(roomId);

    if (room.users.size >= 2) {
      socket.emit('error', { message: '房间已满（最多 2 人）' });
      return;
    }

    currentRoom = roomId;
    currentName = name;
    room.users.set(socket.id, name);
    socket.join(roomId);

    socket.emit('room:joined', {
      roomId,
      userId: socket.id,
      isInitiator: room.users.size === 1
    });

    broadcastRoomInfo(roomId);

    if (room.users.size === 2) {
      const [firstId] = room.users.keys();
      io.to(firstId).emit('room:ready');
    }
  });

  socket.on('signal', (data) => {
    if (!currentRoom) return;
    socket.to(currentRoom).emit('signal', {
      from: socket.id,
      type: data.type,
      payload: data.payload
    });
  });

  socket.on('chat:message', (text) => {
    if (!currentRoom || !text) return;
    io.to(currentRoom).emit('chat:message', {
      from: socket.id,
      name: currentName,
      text: String(text).slice(0, 500)
    });
  });

  socket.on('disconnect', () => {
    if (currentRoom && rooms.has(currentRoom)) {
      const room = rooms.get(currentRoom);
      room.users.delete(socket.id);
      if (room.users.size === 0) {
        rooms.delete(currentRoom);
      } else {
        socket.to(currentRoom).emit('peer:left', { userId: socket.id });
        broadcastRoomInfo(currentRoom);
      }
    }
  });
});

const PORT = process.env.PORT || 3000;
server.listen(PORT, () => {
  console.log(`[signaling] server running on http://localhost:${PORT}`);
});
