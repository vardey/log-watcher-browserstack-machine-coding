const fs = require("fs");

class LogWatcher {
  constructor(filePath, bufferSize = 10, CHUNK_SIZE = 64 * 1024) {
    this.filePath = filePath;
    this.CHUNK_SIZE = CHUNK_SIZE; // bytes to read from the end
    this.bufferSize = bufferSize; // number of lines to read at the startup
    this.lastLines = []; // rolling queue to track last 10 lines read
    this.fileSize = 0;
    this.clients = []; // keep track of websockets clients
  }

  async init() {
    try {
      await this.trackFileSize();
      await this.initBuffer();

      this.startWatching();
    } catch (err) {
      console.error("Init error:", err);
    }
  }

  async initBuffer() {
    try {
      let { fileSize, CHUNK_SIZE, bufferSize, filePath } = this;
      if (fileSize === 0) {
        this.lastLines = [];
        return;
      }

      let position = fileSize;
      let buffer = "";
      let lines = [];

      while (position > 0 && lines.length <= bufferSize) {
        const readSize = Math.min(CHUNK_SIZE, position);
        position -= readSize;

        const chunk = Buffer.alloc(readSize);
        const fd = await fs.promises.open(filePath, "r");
        await fd.read(chunk, 0, readSize, position);
        await fd.close();

        buffer = chunk.toString("utf8") + buffer; // prepend
        lines = buffer.split("\n");
      }

      this.lastLines = lines.slice(-this.bufferSize);
    } catch (err) {
      console.error("Error initializing buffer:", err);
    }
  }

  async trackFileSize() {
    try {
      const stats = await fs.promises.stat(this.filePath);
      this.fileSize = stats.size;
    } catch (err) {
      console.error("Error getting file size:", err);
    }
  }

  startWatching() {
    fs.watchFile(this.filePath, { interval: 100 }, (curr, prev) => {
      if (curr.size > prev.size) {
        const stream = fs.createReadStream(this.filePath, {
          start: prev.size,
          end: curr.size,
          encoding: "utf8",
        });

        let leftover = "";
        stream.on("data", (chunk) => {
          const lines = (leftover + chunk).split("\n");
          leftover = lines.pop();
          console.log("New chunk:", leftover);
          lines.forEach((line) => {
            if (line) {
              this.lastLines.push(line);
              if (this.lastLines.length > this.bufferSize) {
                this.lastLines.shift();
              }
              console.log("Broadcasting line:", line);
              this.broadcast(line);
            }
          });
        });

        stream.on("end", () => {
          if (leftover) {
            this.lastLines.push(leftover);
            if (this.lastLines.length > this.bufferSize) {
              this.lastLines.shift();
            }
            this.broadcast(leftover);
          }
        });
      }
    });
  }

  addClient(ws) {
    this.clients.push(ws);
    if (this.lastLines.length) {
      ws.send(this.lastLines.join("\n") + "\n");
    }
  }

  removeClient(ws) {
    this.clients = this.clients.filter((c) => c !== ws);
  }

  broadcast(line) {
    console.log("Broadcasting:", line);
    this.clients.forEach((client) => {
      client.send(line + "\n");
    });
  }
}

module.exports = LogWatcher;
