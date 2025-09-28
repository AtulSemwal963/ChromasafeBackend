// server.js
const express = require('express');
const http = require('http');
const socketIo = require('socket.io');
const multer = require('multer');
const path = require('path');
const crypto = require('crypto');
const fs = require('fs');
const os = require('os');

const app = express();
const server = http.createServer(app);

// IMPORTANT: Configure CORS properly for Chrome Extensions
// Configure CORS for regular HTTP requests
app.use((req, res, next) => {
  res.header('Access-Control-Allow-Origin', '*');
  res.header('Access-Control-Allow-Methods', 'GET, POST, OPTIONS');
  res.header('Access-Control-Allow-Headers', 'Content-Type');
  next();
});

// Configure Socket.IO
const io = socketIo(server, {
  cors: {
    origin: '*',
    methods: ['GET', 'POST'],
    credentials: false
  },
  // Use both transports for better compatibility
  transports: ['websocket', 'polling'],
  // Enable compatibility mode
  allowEIO3: true,
  // Enable HTTP long-polling fallback
  allowUpgrades: true,
  // Disable WebSocket compression (can cause issues with some clients)
  perMessageDeflate: false,
  // Connection timeout
  connectTimeout: 10000,
  // Enable ping/pong for connection health
  pingTimeout: 60000,
  pingInterval: 25000,
  // Disable cookie
  cookie: false,
  // Enable debug logging
  // debug: true
});

// In-memory storage
const rooms = new Map();
const clientModes = new Map(); // Track client modes: 'sender' or 'receiver'

// Configure multer for file uploads
const storage = multer.diskStorage({
  destination: (req, file, cb) => {
    const uploadDir = path.join(os.tmpdir(), 'chrome-share');
    if (!fs.existsSync(uploadDir)) {
      fs.mkdirSync(uploadDir, { recursive: true });
    }
    cb(null, uploadDir);
  },
  filename: (req, file, cb) => {
    const uniqueSuffix = Date.now() + '-' + Math.round(Math.random() * 1E9);
    cb(null, file.fieldname + '-' + uniqueSuffix + path.extname(file.originalname));
  }
});

const upload = multer({ 
  storage: storage,
  limits: { fileSize: 100 * 1024 * 1024 }
});

// Middleware to handle CORS for regular HTTP requests
app.use((req, res, next) => {
  // Allow requests from Chrome extensions
  res.header('Access-Control-Allow-Origin', '*');
  res.header('Access-Control-Allow-Methods', 'GET, POST, OPTIONS');
  res.header('Access-Control-Allow-Headers', 'Content-Type');
  res.header('Access-Control-Allow-Credentials', 'false');
  
  if (req.method === 'OPTIONS') {
    res.sendStatus(200);
  } else {
    next();
  }
});
app.get('/', (req, res) => {
  res.send("Welcome to ChromaSafe Server")
})
// API endpoint to generate room code
app.post('/api/room', (req, res) => {
  const code = Math.floor(1000 + Math.random() * 9000).toString();
  
  if (!rooms.has(code)) {
    rooms.set(code, { 
      files: [], 
      sockets: new Set(),
      createdAt: Date.now()
    });
  }
  
  setTimeout(() => {
    if (rooms.has(code) && rooms.get(code).sockets.size === 0) {
      rooms.delete(code);
    }
  }, 30 * 60 * 1000);
  
  res.json({ code });
});

// File upload endpoint
app.post('/api/upload/:roomId', upload.single('file'), (req, res) => {
  const { roomId } = req.params;
  
  if (!rooms.has(roomId)) {
    return res.status(404).json({ error: 'Room not found' });
  }
  
  if (!req.file) {
    return res.status(400).json({ error: 'No file uploaded' });
  }
  
  const fileData = {
    id: crypto.randomUUID(),
    originalName: req.file.originalname,
    path: req.file.path,
    size: req.file.size,
    mimeType: req.file.mimetype,
    uploadedAt: new Date()
  };
  
  const room = rooms.get(roomId);
  room.files.push(fileData);
  
  io.to(roomId).emit('file-received', {
    id: fileData.id,
    name: fileData.originalName,
    size: fileData.size,
    mimeType: fileData.mimetype
  });
  
  res.json({ success: true, fileId: fileData.id });
});

// Download endpoint
app.get('/api/download/:roomId/:fileId', (req, res) => {
  const { roomId, fileId } = req.params;
  
  if (!rooms.has(roomId)) {
    return res.status(404).json({ error: 'Room not found' });
  }
  
  const room = rooms.get(roomId);
  const file = room.files.find(f => f.id === fileId);
  
  if (!file) {
    return res.status(404).json({ error: 'File not found' });
  }
  
  res.setHeader('Content-Disposition', `attachment; filename="${file.originalName}"`);
  res.setHeader('Content-Type', file.mimeType);
  res.setHeader('Content-Length', file.size);
  
  const fileStream = fs.createReadStream(file.path);
  fileStream.pipe(res);
  
  fileStream.on('end', () => {
    fs.unlink(file.path, () => {});
    room.files = room.files.filter(f => f.id !== fileId);
  });
  
  fileStream.on('error', (err) => {
    console.error('File stream error:', err);
    res.status(500).end();
  });
});

// WebSocket connection handling
io.on('connection', (socket) => {
  console.log('✅ New client connected:', socket.id);
  socket.on('set-mode', ({ mode }) => {
    console.log(`Client ${socket.id} set mode to:`, mode);
    clientModes.set(socket.id, mode);
    
    // If this is a receiver, send them all existing files
    if (mode === 'receiver' && socket.roomId) {
      const room = rooms.get(socket.roomId);
      if (room && room.files.length > 0) {
        socket.emit('existing-files', room.files.map(f => ({
          id: f.id,
          name: f.originalName,
          size: f.size,
          uploadedAt: f.uploadedAt
        })));
      }
    }
  });
  
  socket.on('join-room', (roomId, callback) => {
    console.log(`📥 Client ${socket.id} attempting to join room:`, roomId);
    
    // Validate room ID
    if (typeof roomId !== 'string' || !/^\d{4}$/.test(roomId)) {
      const error = 'Invalid room ID. Must be a 4-digit number.';
      console.error(error);
      if (typeof callback === 'function') {
        callback({ error });
      }
      socket.emit('room-error', error);
      return;
    }
    
    // Create room if it doesn't exist
    if (!rooms.has(roomId)) {
      console.log(`Creating new room: ${roomId}`);
      rooms.set(roomId, { 
        files: [], 
        sockets: new Set(),
        senders: new Set(),
        receivers: new Set(),
        createdAt: new Date()
      });
    }
    
    const room = rooms.get(roomId);
    
    // Leave any existing room
    if (socket.roomId) {
      const oldRoom = rooms.get(socket.roomId);
      if (oldRoom) {
        oldRoom.sockets.delete(socket.id);
        oldRoom.senders.delete(socket.id);
        oldRoom.receivers.delete(socket.id);
        console.log(`Client ${socket.id} left room ${socket.roomId}`);
      }
    }
    
    try {
      // Join new room and update room state
      socket.join(roomId);
      socket.roomId = roomId;
      room.sockets.add(socket.id);
      
      console.log(`✅ Client ${socket.id} successfully joined room ${roomId}`);
      console.log(`Room ${roomId} now has ${room.sockets.size} clients`);
      
      // Send success response
      const response = { 
        success: true, 
        roomId,
        clientCount: room.sockets.size
      };
      
      if (typeof callback === 'function') {
        callback(response);
      }
      socket.emit('room-joined', response);
      
    } catch (error) {
      console.error('Error joining room:', error);
      const errorMsg = 'Failed to join room. Please try again.';
      if (typeof callback === 'function') {
        callback({ error: errorMsg });
      }
      socket.emit('room-error', errorMsg);
    }
    
    // Client will send set-mode after joining
  });
  
  socket.on('disconnect', () => {
    console.log(`🔌 Client disconnected: ${socket.id}`);
    
    if (socket.roomId) {
      const room = rooms.get(socket.roomId);
      if (room) {
        room.sockets.delete(socket.id);
        room.senders.delete(socket.id);
        room.receivers.delete(socket.id);
        console.log(`🚪 Socket ${socket.id} left room ${socket.roomId}`);
        
        // Clean up empty rooms
        if (room.sockets.size === 0) {
          console.log(`🧹 Cleaning up empty room: ${socket.roomId}`);
          rooms.delete(socket.roomId);
        }
      }
      
      // Clean up client mode
      clientModes.delete(socket.id);
    }
  });
});

const PORT = process.env.PORT || 3000;
server.listen(PORT, '0.0.0.0', () => {
  console.log(`🚀 Server running on http://localhost:${PORT}`);
  console.log('Make sure your Chrome extension is loaded and server running!');
});
