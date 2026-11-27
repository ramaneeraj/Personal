const express = require("express");
const http = require("http");
const { Server } = require("socket.io");

const app = express();
const server = http.createServer(app);
const io = new Server(server);

app.use(express.static("public"));

const waitingQueue = []; // Array of { socketId, tags, timer }
const partners = new Map(); // socket.id -> partnerSocket.id
const TAG_WAIT_MS = 5000; // Wait 5s for an interest match before falling back to any user

function normalizeTags(rawTags) {
  if (!Array.isArray(rawTags)) return [];
  const cleaned = rawTags
    .map((t) => (typeof t === "string" ? t.trim().toLowerCase() : ""))
    .filter(Boolean);
  return [...new Set(cleaned)].slice(0, 5); // Up to 5 unique lowercase tags
}

function hasSharedTag(tagsA, tagsB) {
  if (!tagsA.length || !tagsB.length) return false;
  const setB = new Set(tagsB);
  return tagsA.some((tag) => setB.has(tag));
}

function removeFromQueue(socketId) {
  const idx = waitingQueue.findIndex((entry) => entry.socketId === socketId);
  if (idx !== -1) {
    const [removed] = waitingQueue.splice(idx, 1);
    if (removed.timer) clearTimeout(removed.timer);
    return removed;
  }
  return null;
}

function pairUsers(socketA, socketB, matchedTag = null) {
  removeFromQueue(socketA.id);
  removeFromQueue(socketB.id);

  partners.set(socketA.id, socketB.id);
  partners.set(socketB.id, socketA.id);

  socketA.emit("matched", { initiator: true, matchedTag });
  socketB.emit("matched", { initiator: false, matchedTag });
}

function findMatchFor(socket, tags) {
  // 1. First look for someone waiting who shares at least one interest tag
  if (tags.length > 0) {
    for (const entry of waitingQueue) {
      if (entry.socketId === socket.id) continue;
      const candidateSocket = io.sockets.sockets.get(entry.socketId);
      if (!candidateSocket || !candidateSocket.connected) continue;

      const commonTag = tags.find((t) => entry.tags.includes(t));
      if (commonTag || hasSharedTag(tags, entry.tags)) {
        return { partnerSocket: candidateSocket, matchedTag: commonTag || null };
      }
    }
  }

  // 2. Otherwise pair with the first available user in the queue
  for (const entry of waitingQueue) {
    if (entry.socketId === socket.id) continue;
    const candidateSocket = io.sockets.sockets.get(entry.socketId);
    if (candidateSocket && candidateSocket.connected) {
      return { partnerSocket: candidateSocket, matchedTag: null };
    }
  }

  return null;
}

function enqueueUser(socket, rawTags = []) {
  const tags = normalizeTags(rawTags);
  removeFromQueue(socket.id);

  const match = findMatchFor(socket, tags);
  if (match) {
    pairUsers(socket, match.partnerSocket, match.matchedTag);
    return;
  }

  socket.emit("waiting", { tags });

  const entry = {
    socketId: socket.id,
    tags,
    timer: null
  };

  // If user entered tags and no tag match appeared in 5s, allow pairing with anyone
  if (tags.length > 0) {
    entry.timer = setTimeout(() => {
      const stillWaiting = waitingQueue.find((item) => item.socketId === socket.id);
      if (!stillWaiting) return;

      stillWaiting.tags = []; // Clear tag restriction to fall back to general pool
      const fallbackMatch = findMatchFor(socket, []);
      if (fallbackMatch) {
        pairUsers(socket, fallbackMatch.partnerSocket, null);
      }
    }, TAG_WAIT_MS);
  }

  waitingQueue.push(entry);
}

function unpairUser(socket, requeueSelf = false, nextTags = []) {
  removeFromQueue(socket.id);

  const partnerId = partners.get(socket.id);
  partners.delete(socket.id);

  if (partnerId) {
    partners.delete(partnerId);
    const partnerSocket = io.sockets.sockets.get(partnerId);
    if (partnerSocket) {
      partnerSocket.emit("partner-left");
      enqueueUser(partnerSocket, []);
    }
  }

  if (requeueSelf) {
    enqueueUser(socket, nextTags);
  }
}

io.on("connection", (socket) => {
  console.log("Connected:", socket.id);
  enqueueUser(socket, []);

  socket.on("chat-message", (text) => {
    const cleanText = typeof text === "string" ? text.trim() : "";
    if (!cleanText) return;
    const partnerId = partners.get(socket.id);
    if (partnerId) io.to(partnerId).emit("chat-message", cleanText);
  });
  
  // Relay typing indicator
  socket.on("typing", (isTyping) => {
    const partnerId = partners.get(socket.id);
    if (partnerId) io.to(partnerId).emit("typing", Boolean(isTyping));
  });

  socket.on("offer", (offer) => {
    const partnerId = partners.get(socket.id);
    if (partnerId) io.to(partnerId).emit("offer", offer);
  });

  socket.on("answer", (answer) => {
    const partnerId = partners.get(socket.id);
    if (partnerId) io.to(partnerId).emit("answer", answer);
  });

  socket.on("ice-candidate", (candidate) => {
    const partnerId = partners.get(socket.id);
    if (partnerId) io.to(partnerId).emit("ice-candidate", candidate);
  });

  socket.on("next", (rawTags) => {
    unpairUser(socket, true, rawTags);
  });
  
  socket.on("stop", () => {
    unpairUser(socket, false);
    socket.emit("stopped");
  });

  socket.on("disconnect", () => {
    console.log("Disconnected:", socket.id);
    unpairUser(socket, false);
  });
});

const PORT = process.env.PORT || 3000;
server.listen(PORT, () => {
  console.log(`Server running on http://localhost:${PORT}`);
});