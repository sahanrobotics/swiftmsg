const express = require('express');
const http = require('http');
const { Server } = require('socket.io');
const admin = require('firebase-admin');
const cors = require('cors');
const cookieParser = require('cookie-parser');
const crypto = require('crypto');
const path = require('path');

// --- CONFIGURATION ---
const PORT = process.env.PORT || 3001;
const MESSAGE_EXPIRATION_HOURS = 1;
const BAN_THRESHOLD = 3;
const REPUTATION_PENALTY = 10;
// --- ADDED: Secret for Cron Job (set this in your Vercel Environment Variables) ---
const CRON_SECRET = process.env.CRON_SECRET;

// --- FIREBASE SETUP ---
// NOTE: For Vercel, it is highly recommended to store your service account key in environment variables
// instead of committing the service.json file.
// See: https://vercel.com/docs/projects/environment-variables/sensitive-environment-variables
// Since this file is in /api, the path to the root is `../`.
const serviceAccount = require('../service.json');
admin.initializeApp({
  credential: admin.credential.cert(serviceAccount),
  databaseURL: `https://swiftmsg-5c175-default-rtdb.asia-southeast1.firebasedatabase.app/`
});
const db = admin.database();
console.log('Firebase Admin initialized.');

// --- EXPRESS APP SETUP ---
const app = express();
app.use(cors({ origin: 'http://localhost:5173', credentials: true }));
app.use(express.json());
app.use(cookieParser());
const server = http.createServer(app);

// --- SOCKET.IO SETUP ---
const io = new Server(server, {
  cors: {
    origin: 'http://localhost:5173',
    methods: ['GET', 'POST'],
    credentials: true
  }
});

// --- DATA REFERENCES ---
const usersRef = db.ref('users');
const roomsRef = db.ref('rooms');

// --- HELPER FUNCTION (Unchanged) ---
async function generateUniqueUsername(baseUsername) {
  let uniqueUsername = '';
  let isUnique = false;
  let attempts = 0;

  while (!isUnique && attempts < 10) {
    const randomString = crypto.randomBytes(5).toString('hex');
    const potentialUsername = `${baseUsername}-${randomString}`;
    
    const snapshot = await usersRef.orderByChild('username').equalTo(potentialUsername).once('value');
    if (!snapshot.exists()) {
      isUnique = true;
      uniqueUsername = potentialUsername;
    }
    attempts++;
  }

  if (!uniqueUsername) {
    uniqueUsername = `${baseUsername}-${Date.now()}`;
  }

  return uniqueUsername;
}


// --- API ENDPOINTS (Unchanged) ---
app.post('/create-user', async (req, res) => {
    const { username, gender, country } = req.body;

    if (!username || username.trim().length < 3 || !gender || !country) {
        return res.status(400).json({ error: 'Invalid data provided. All fields are required.' });
    }

    try {
        const uniqueUsername = await generateUniqueUsername(username.trim());
        const newUserRef = usersRef.push();
        const userId = newUserRef.key;
        const user = {
            id: userId,
            username: uniqueUsername,
            gender,
            country,
            reportCount: 0,
            reputationLevel: 100,
            isOnline: true,
        };
        await newUserRef.set(user);
        return res.status(201).json(user);
    } catch (error) {
        console.error("Error creating user:", error);
        return res.status(500).json({ error: 'An internal server error occurred.' });
    }
});

// --- ADDED: Cron Job Endpoint for Deleting Old Messages ---
app.get('/api/cron/delete-old-messages', async (req, res) => {
    // Secure the endpoint to prevent unauthorized access
    if (req.headers.authorization !== `Bearer ${CRON_SECRET}`) {
        return res.status(401).send('Unauthorized');
    }

    console.log('Running cron job to delete old messages...');
    try {
        const cutoff = new Date(Date.now() - MESSAGE_EXPIRATION_HOURS * 60 * 60 * 1000).toISOString();
        const roomsSnapshot = await roomsRef.once('value');
        if (!roomsSnapshot.exists()) {
            return res.status(200).send('No rooms to process.');
        }

        let totalDeleted = 0;
        const promises = [];

        roomsSnapshot.forEach(roomSnap => {
            const roomId = roomSnap.key;
            const messagesQuery = roomsRef.child(roomId).child('messages').orderByChild('timestamp').endAt(cutoff);
            
            const promise = messagesQuery.once('value').then(snapshot => {
                const updates = {};
                snapshot.forEach(child => {
                    updates[child.key] = null;
                });
                const count = Object.keys(updates).length;
                if (count > 0) {
                    totalDeleted += count;
                    console.log(`Deleting ${count} old messages from room ${roomId}`);
                    return roomsRef.child(roomId).child('messages').update(updates);
                }
            });
            promises.push(promise);
        });

        await Promise.all(promises);
        const logMessage = `Cron job finished. Deleted a total of ${totalDeleted} messages.`;
        console.log(logMessage);
        res.status(200).send(logMessage);

    } catch (error) {
        console.error('Error during cron job:', error);
        res.status(500).send('Internal Server Error');
    }
});


// --- SOCKET.IO LOGIC ---
// REMOVED: The stateful userSockets variable, which is not suitable for serverless.
io.on('connection', (socket) => {
  console.log(`Socket connected: ${socket.id}`);

  // --- MODIFIED: 'authenticate' handler ---
  socket.on('authenticate', async (userId) => {
    if (!userId) {
      return socket.emit('authFailed');
    }
    try {
      const userSnapshot = await usersRef.child(userId).once('value');
      if (userSnapshot.exists()) {
        const user = userSnapshot.val();

        if (user.isBanned) {
          console.log(`Banned user ${user.username} [${userId}] attempted to connect.`);
          return socket.emit('authFailed'); 
        }

        await usersRef.child(userId).update({ isOnline: true });
        // REMOVED: userSockets[userId] = socket.id;
        socket.userId = userId;
        socket.emit('userRegistered', user);
        console.log(`User ${user.username} reconnected.`);
        
        const allUsersSnapshot = await usersRef.once('value');
        const allUsers = [];
        allUsersSnapshot.forEach(snap => {
            allUsers.push({ id: snap.key, ...snap.val() });
        });
        io.emit('usersUpdated', allUsers);

      } else {
        socket.emit('authFailed');
      }
    } catch (error) {
      console.error("Auth error:", error);
      socket.emit('authFailed');
    }
  });

  // Join Room (Unchanged)
  socket.on('joinRoom', async ({ userId, roomId }) => {
    if (socket.currentRoom) {
      socket.leave(socket.currentRoom);
    }
    socket.join(roomId);
    socket.currentRoom = roomId;

    const messagesSnapshot = await roomsRef.child(roomId).child('messages').orderByChild('timestamp').limitToLast(50).once('value');
    const messages = [];
    messagesSnapshot.forEach(snap => {
      messages.push({ id: snap.key, ...snap.val() });
    });

    const allUsersSnapshot = await usersRef.once('value');
    const allUsers = [];
    allUsersSnapshot.forEach(snap => {
        allUsers.push({ id: snap.key, ...snap.val() });
    });
    
    socket.emit('initialRoomData', { messages, users: allUsers });
    io.emit('usersUpdated', allUsers);
  });

  // sendMessage (Unchanged)
  socket.on('sendMessage', async ({ userId, roomId, content }) => {
    const userSnapshot = await usersRef.child(userId).once('value');
    if (!userSnapshot.exists()) return;
    const user = userSnapshot.val();

    if (user.isBanned) {
      console.log(`Banned user ${user.username} [${userId}] attempted to send a message.`);
      socket.emit('actionFailed', { message: 'You have been banned and cannot send messages.' });
      return;
    }

    const newMessage = {
      username: user.username,
      content,
      timestamp: new Date().toISOString(),
      gender: user.gender,
      country: user.country,
      reputationLevel: user.reputationLevel,
      reportCount: user.reportCount,
      userId: userId
    };
    const newMessageRef = await roomsRef.child(roomId).child('messages').push(newMessage);
    io.to(roomId).emit('receiveMessage', { id: newMessageRef.key, ...newMessage });
  });

  // reportUser (Unchanged)
  socket.on('reportUser', async ({ reportingUserId, targetUsername, reason }) => {
    const targetUserQuery = await usersRef.orderByChild('username').equalTo(targetUsername).limitToFirst(1).once('value');
    if (targetUserQuery.exists()) {
        const [targetUserId, targetUserData] = Object.entries(targetUserQuery.val())[0];
        
        if (reportingUserId === targetUserId) return;

        const newReportCount = (targetUserData.reportCount || 0) + 1;
        const currentReputation = targetUserData.reputationLevel || 100;
        const newReputationLevel = Math.max(0, currentReputation - REPUTATION_PENALTY);
        
        const updates = {
          reportCount: newReportCount,
          reputationLevel: newReputationLevel
        };

        if (newReportCount >= BAN_THRESHOLD) {
          updates.isBanned = true;
          console.log(`User ${targetUsername} [${targetUserId}] has been automatically banned.`);
        }
        
        await usersRef.child(targetUserId).update(updates);

        const allUsersSnapshot = await usersRef.once('value');
        const allUsers = [];
        allUsersSnapshot.forEach(snap => {
            allUsers.push({ id: snap.key, ...snap.val() });
        });
        io.emit('usersUpdated', allUsers);
    }
  });

  // Disconnect (Unchanged logic, minor modification)
  socket.on('disconnect', async () => {
    console.log(`Socket disconnected: ${socket.id}`);
    if (socket.userId) {
      await usersRef.child(socket.userId).update({ isOnline: false });
      // REMOVED: delete userSockets[socket.userId];

      const allUsersSnapshot = await usersRef.once('value');
      const allUsers = [];
      allUsersSnapshot.forEach(snap => {
          allUsers.push({ id: snap.key, ...snap.val() });
      });
      io.emit('usersUpdated', allUsers);
    }
  });
});

// --- REMOVED: BACKGROUND JOB (setInterval) ---
// This is replaced by the /api/cron/delete-old-messages endpoint and a Vercel Cron Job.

// --- MODIFIED: SERVER EXPORT FOR VERCEL ---
// We do not call server.listen(). Vercel handles this automatically.
// We export the http server instance so Vercel can handle both standard
// HTTP requests and WebSocket upgrade requests.
module.exports = server;