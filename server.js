const http = require("http");
const express = require("express");
const WebSocket = require("ws");
const path = require("path");

const LogWatcher = require("./logWatcher");
const logRouter = require("./routes");

const app = express();
const server = http.createServer(app);
const wss = new WebSocket.Server({ server });

const LOG_FILE = path.join(__dirname, "app.log");

// Set up routes
app.use("/log", logRouter);

// Create log watcher
// const watcher = new LogWatcher(LOG_FILE, 10);
const altWatcher = new LogWatcher(LOG_FILE, 10, 64 * 1024);

// WebSocket connections
wss.on("connection", (ws) => {
  console.log("New client connected");
  altWatcher.addClient(ws);
});
wss.on("close", (ws) => {
  console.log("Client disconnected");
  altWatcher.removeClient(ws);
});

// Start server
server.listen(3000, async () => {
  try {
    await altWatcher.init();
    console.log("Server running at http://localhost:3000/log");
  } catch (e) {
    console.error("Failed to server", e);
  }
});
