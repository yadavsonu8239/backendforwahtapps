const express = require('express');
require('dotenv').config();
const fs = require('fs');
const path = require('path');
const mongoose = require('mongoose');
const cron = require('node-cron');
const { Client, LocalAuth } = require('whatsapp-web.js');
const qrcode = require('qrcode-terminal');
const QRCode = require('qrcode');
const moment = require('moment-timezone');
const cors = require('cors');
const http = require('http');
const { Server } = require('socket.io');

const app = express();
const server = http.createServer(app);
const io = new Server(server, {
  cors: {
    origin: '*',
    methods: ['GET', 'POST']
  }
});
const PORT = process.env.PORT || 5000;
const DATA_FILE = path.join(__dirname, 'data.json');
// MongoDB connection. Prefer environment variable, fallback to provided credentials.
// Password contains '@' so it must be URL-encoded: sanjeet@12345 -> sanjeet%4012345
if (!process.env.MONGODB_URI) {
  console.error('MONGODB_URI environment variable is required');
  process.exit(1);
}
const MONGODB_URI = process.env.MONGODB_URI;

// Mongoose schema & model for schedules
const scheduleSchema = new mongoose.Schema({
  recipient: { type: String, required: true },
  type: { type: String, default: 'contact' },
  message: { type: String, required: true },
  time: { type: String, required: true },
  recurring: { type: Boolean, default: false },
  frequency: { type: String, default: 'once' },
  dayOfWeek: { type: String, default: '' },
  createdAt: { type: Date, default: Date.now }
});
const ScheduleModel = mongoose.models.Schedule || mongoose.model('Schedule', scheduleSchema);

// connect to MongoDB
mongoose.connect(MONGODB_URI, { useNewUrlParser: true, useUnifiedTopology: true })
  .then(() => console.log('Connected to MongoDB'))
  .catch(err => console.warn('MongoDB connection failed:', err.message));
const TIMEZONE = 'Asia/Kolkata';

app.use(express.json());
app.use(cors());

// Load or initialize schedule data
// Keep an in-memory cache for scheduling jobs; authoritative storage is MongoDB
let schedules = [];

async function loadSchedules() {
  try {
    // load from DB first
    const docs = await ScheduleModel.find({}).lean().exec();
    // if DB empty but file exists, migrate from file
    if ((!docs || docs.length === 0) && fs.existsSync(DATA_FILE)) {
      try {
        const data = JSON.parse(fs.readFileSync(DATA_FILE));
        const toInsert = data.map(s => ({
          recipient: s.recipient || s.number || '',
          type: s.type || (s.number ? 'contact' : 'contact'),
          message: s.message,
          time: s.time,
          recurring: s.recurring || false,
          frequency: s.frequency || 'once',
          dayOfWeek: s.dayOfWeek || ''
        }));
        if (toInsert.length) {
          await ScheduleModel.insertMany(toInsert);
          console.log('Migrated schedules from file to MongoDB');
        }
        return toInsert;
      } catch (e) {
        console.warn('Failed to migrate file data to DB', e.message);
        return [];
      }
    }
    return docs || [];
  } catch (err) {
    console.warn('Failed to load schedules from DB:', err.message);
    // fallback to file if DB not available
    if (fs.existsSync(DATA_FILE)) {
      try { return JSON.parse(fs.readFileSync(DATA_FILE)); } catch { return []; }
    }
    return [];
  }
}

// WhatsApp client setup
// Use a stable clientId so multiple runs/processes don't collide on auth folder
// and pass conservative puppeteer args to avoid sandbox/file-lock issues on Windows.
const client = new Client({
  authStrategy: new LocalAuth({ clientId: 'schedules-client' }),
  puppeteer: {
    headless: true,
    args: [
      '--no-sandbox',
      '--disable-setuid-sandbox',
      '--disable-dev-shm-usage',
      '--disable-accelerated-2d-canvas',
      '--no-zygote',
      '--single-process'
    ]
  }
});

// Store latest QR code
let latestQR = null;

client.on('qr', (qr) => {
  latestQR = qr;
  // Emit QR to all connected clients as data URL
  QRCode.toDataURL(qr, (err, url) => {
    if (!err) {
      io.emit('qr', url);
    }
  });
  qrcode.generate(qr, { small: true });
  console.log('Scan the QR code above to log in to WhatsApp.');
});

client.on('ready', () => {
  io.emit('ready');
  console.log('WhatsApp client is ready!');
});

client.initialize();

// WebSocket connection for QR code
io.on('connection', (socket) => {
  // Send latest QR if available
  if (latestQR) {
    QRCode.toDataURL(latestQR, (err, url) => {
      if (!err) {
        socket.emit('qr', url);
      }
    });
  }
  socket.on('disconnect', () => { });
});

// Helper: format recipient
function formatRecipient(recipient, type) {
  if (type === 'group') {
    // Group IDs end with @g.us
    if (recipient.includes('@g.us')) return recipient;
    return recipient + '@g.us';
  } else {
    // Contact: remove non-digits, ensure starts with country code
    let num = recipient.replace(/\D/g, '');
    if (num.startsWith('91')) return num + '@c.us';
    if (num.startsWith('0')) num = num.slice(1);
    return '91' + num + '@c.us';
  }
}
// small helper: check if the whatsapp client appears ready
function isClientReady() {
  try {
    // client.info is set when logged in; fallback to checking client.pupPage
    return !!(client && client.info && (client.info.wid || client.info.me));
  } catch (e) {
    return false;
  }
}

// tryUnlink: attempt to unlink a path with retries to mitigate Windows EBUSY locks
function tryUnlink(targetPath, attempts = 5, delayMs = 200) {
  return new Promise((resolve) => {
    let tries = 0;
    function attempt() {
      tries += 1;
      try {
        if (fs.existsSync(targetPath)) {
          fs.unlinkSync(targetPath);
        }
        return resolve(true);
      } catch (err) {
        if (tries >= attempts) return resolve(false);
        setTimeout(attempt, delayMs);
      }
    }
    attempt();
  });
}


// Schedule WhatsApp message
function scheduleMessage(schedule) {
  const { recipient, type, message, time, recurring, frequency, dayOfWeek } = schedule;
  const [hour, minute] = time.split(':').map(Number);
  const now = moment().tz(TIMEZONE);
  let cronTime;

  if (!recurring || frequency === 'once') {
    // One-time
    let sendTime = moment().tz(TIMEZONE).hour(hour).minute(minute).second(0);
    if (sendTime.isBefore(now)) sendTime.add(1, 'day');
    cronTime = `${sendTime.minute()} ${sendTime.hour()} ${sendTime.date()} ${sendTime.month() + 1} *`;
  } else if (frequency === 'daily') {
    // Every day at time
    cronTime = `${minute} ${hour} * * *`;
  } else if (frequency === 'weekly') {
    // Every week on dayOfWeek at time
    const dow = dayOfWeek !== undefined ? dayOfWeek : now.day();
    cronTime = `${minute} ${hour} * * ${dow}`;
  } else if (frequency === 'monthly') {
    // Every month on dayOfMonth at time (assume 1st for now)
    cronTime = `${minute} ${hour} 1 * *`;
  }

  cron.schedule(cronTime, async () => {
    try {
      const formatted = formatRecipient(recipient, type);
      await safeSendMessage(formatted, message);
      console.log(`Message sent to ${recipient} (${type}) at ${moment().format()}`);
    } catch (err) {
      console.error('Failed to send message:', err);
    }
  }, {
    timezone: TIMEZONE,
  });
}

// small util: sleep
function sleep(ms) {
  return new Promise(resolve => setTimeout(resolve, ms));
}

// safe wrappers to mitigate transient puppeteer 'Execution context was destroyed' errors
async function safeGetChats(retries = 3, delayMs = 500) {
  for (let i = 0; i < retries; i++) {
    try {
      if (!isClientReady()) throw new Error('WhatsApp client not ready');
      const chats = await client.getChats();
      return chats;
    } catch (err) {
      const isTransient = /Execution context was destroyed|Protocol error|target closed|Session closed/i.test(err.message || '');
      console.warn(`safeGetChats attempt ${i + 1} failed: ${err.message}`);
      if (!isTransient || i === retries - 1) throw err;
      await sleep(delayMs);
    }
  }
}

async function safeSendMessage(formatted, message, retries = 2, delayMs = 500) {
  for (let i = 0; i < retries; i++) {
    try {
      if (!isClientReady()) throw new Error('WhatsApp client not ready');
      return await client.sendMessage(formatted, message);
    } catch (err) {
      const isTransient = /Execution context was destroyed|Protocol error|target closed|Session closed/i.test(err.message || '');
      console.warn(`safeSendMessage attempt ${i + 1} failed: ${err.message}`);
      if (!isTransient || i === retries - 1) throw err;
      await sleep(delayMs);
    }
  }
}

// Attempt gentle reconnects for common client lifecycle events
client.on('disconnected', async (reason) => {
  console.warn('WhatsApp client disconnected:', reason);
  try {
    // try a short wait then re-initialize if possible
    await sleep(2000);
    try {
      await client.initialize();
      console.log('WhatsApp client re-initialized after disconnect');
    } catch (e) {
      console.warn('Re-initialize after disconnect failed:', e.message);
    }
  } catch (e) {
    console.warn('Error handling disconnected event', e.message);
  }
});

client.on('auth_failure', (msg) => {
  console.warn('WhatsApp auth failure:', msg);
});


// Load schedules from DB/file and schedule on startup
loadSchedules().then(list => {
  schedules = Array.isArray(list) ? list : [];
  schedules.forEach(scheduleMessage);
}).catch(err => console.warn('Failed to initialize schedules:', err.message));

// API: schedule a message
app.post('/schedule', (req, res) => {
  const { recipient, type = 'contact', message, time, recurring = false, frequency = 'once', dayOfWeek } = req.body;
  if (!recipient || !message || !time) {
    return res.status(400).json({ error: 'Missing fields' });
  }
  const schedule = { recipient, type, message, time, recurring, frequency, dayOfWeek };
  console.log('Received schedule request:', schedule);
  // store in DB
  ScheduleModel.create(schedule).then(doc => {
    schedules.push(doc.toObject());
    scheduleMessage(doc);
    res.json({ success: true, schedule: doc });
  }).catch(err => {
    console.error('Failed to save schedule to DB:', err.message);
    // fallback to file
    schedules.push(schedule);
    try { fs.writeFileSync(DATA_FILE, JSON.stringify(schedules, null, 2)); } catch (e) { console.warn('Failed to write to file fallback', e.message); }
    scheduleMessage(schedule);
    res.json({ success: true, schedule });
  });
});

// API: get all scheduled messages
app.get('/schedules', (req, res) => {
  // Return freshest data from DB if possible
  ScheduleModel.find({}).lean().then(docs => res.json(docs)).catch(() => res.json(schedules));
});

// GET /groups - list groups available in the logged-in WhatsApp account
app.get('/groups', async (req, res) => {
  try {
    // Ensure client is ready
    if (!isClientReady()) return res.status(503).json({ error: 'WhatsApp client not ready' });
    const chats = await safeGetChats().catch(err => { throw err; });
    const groups = chats
      .filter(c => c.isGroup)
      .map(g => ({ id: g.id._serialized, name: g.name || '(no name)' }));
    res.json(groups);
  } catch (err) {
    console.error('Failed to list groups', err);
    res.status(500).json({ error: 'Failed to list groups' });
  }
});

// POST /sendByGroupName - send an immediate message by matching group name
app.post('/sendByGroupName', async (req, res) => {
  const { groupName, message } = req.body;
  if (!groupName || !message) return res.status(400).json({ error: 'Missing groupName or message' });

  try {
    const chats = await safeGetChats();
    // exact case-insensitive match first
    let group = chats.find(c => c.isGroup && (c.name || '').toLowerCase() === groupName.toLowerCase());
    // fallback to partial match
    if (!group) {
      const matches = chats.filter(c => c.isGroup && (c.name || '').toLowerCase().includes(groupName.toLowerCase()));
      if (matches.length === 1) group = matches[0];
      else if (matches.length > 1) {
        return res.status(300).json({ error: 'Multiple matches', matches: matches.map(m => ({ id: m.id._serialized, name: m.name })) });
      }
    }

    if (!group) return res.status(404).json({ error: 'Group not found' });

    await safeSendMessage(group.id._serialized, message);
    res.json({ success: true, id: group.id._serialized, name: group.name });
  } catch (err) {
    console.error('Failed to send to group', err);
    res.status(500).json({ error: 'Failed to send message' });
  }
});
server.listen(PORT, () => {
  console.log(`Server running on http://localhost:${PORT}`);
});

// Graceful shutdown to prevent orphaned chromium processes and file locks.
async function shutdown(signal) {
  console.log(`Received ${signal}. Shutting down...`);
  try {
    // stop accepting new connections
    server.close(() => console.log('HTTP server closed'));
  } catch (e) { console.warn('Error closing server', e.message); }
  try {
    if (client) {
      // destroy the whatsapp client to close puppeteer/browser
      await client.destroy();
      console.log('WhatsApp client destroyed');
    }
  } catch (e) { console.warn('Error destroying WhatsApp client', e.message); }
  try {
    await mongoose.disconnect();
    console.log('Mongoose disconnected');
  } catch (e) { console.warn('Error disconnecting mongoose', e.message); }

  // best-effort: remove Cookies file if it remains locked by previous runs
  const cookiePath = path.join(__dirname, '.wwebjs_auth', 'session', 'Default', 'Cookies');
  tryUnlink(cookiePath).then(ok => {
    if (ok) console.log('Attempted to unlink Cookies file (if present)');
    else console.log('Could not unlink Cookies file; it may still be held by another process');
    process.exit(0);
  });
}

process.on('SIGINT', () => shutdown('SIGINT'));
process.on('SIGTERM', () => shutdown('SIGTERM'));
