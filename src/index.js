const express = require("express");
const http = require("http");
const { WebSocketServer, WebSocket } = require("ws");
const cors = require("cors");

const app = express();
app.use(cors());
app.use(express.json());

app.get("/api/healthz", (_req, res) => res.json({ status: "ok" }));
app.get("/", (_req, res) => res.json({ service: "GuardianEye Relay", status: "online" }));

const server = http.createServer(app);
const wss = new WebSocketServer({ noServer: true });

// rooms[pairCode] = { parent, child }
const rooms = new Map();

server.on("upgrade", (req, socket, head) => {
  if (req.url === "/api/ws") {
    wss.handleUpgrade(req, socket, head, (ws) => wss.emit("connection", ws, req));
  } else {
    socket.destroy();
  }
});

wss.on("connection", (ws) => {
  let myInfo = null;

  ws.on("message", (raw) => {
    try {
      const msg = JSON.parse(raw.toString());

      if (msg.type === "register") {
        const role = msg.role;
        const pairCode = String(msg.pair_code || "").trim();
        if (!pairCode || (role !== "parent" && role !== "child")) {
          ws.send(JSON.stringify({ type: "error", message: "invalid registration" }));
          return;
        }

        myInfo = { ws, role, pairCode };
        if (!rooms.has(pairCode)) rooms.set(pairCode, {});
        const room = rooms.get(pairCode);

        const prev = room[role];
        if (prev && prev.ws !== ws && prev.ws.readyState === WebSocket.OPEN) {
          prev.ws.close(1000, "replaced");
        }
        room[role] = myInfo;

        ws.send(JSON.stringify({ type: "auth_ok", role }));
        console.log(`[${new Date().toISOString()}] ${role} registered pair=${pairCode}`);

        const peer = role === "parent" ? room.child : room.parent;
        if (peer && peer.ws.readyState === WebSocket.OPEN) {
          ws.send(JSON.stringify({ type: "peer_connected" }));
          peer.ws.send(JSON.stringify({ type: "peer_connected" }));
          console.log(`[${new Date().toISOString()}] pair CONNECTED pair=${pairCode}`);
        }
        return;
      }

      if (!myInfo) return;
      const room = rooms.get(myInfo.pairCode);
      if (!room) return;
      const peer = myInfo.role === "parent" ? room.child : room.parent;
      if (peer && peer.ws.readyState === WebSocket.OPEN) {
        peer.ws.send(raw.toString());
      }
    } catch (_) {}
  });

  ws.on("close", () => {
    if (!myInfo) return;
    const room = rooms.get(myInfo.pairCode);
    if (!room) return;
    if (room[myInfo.role] === myInfo) delete room[myInfo.role];
    const peer = myInfo.role === "parent" ? room.child : room.parent;
    if (peer && peer.ws.readyState === WebSocket.OPEN) {
      peer.ws.send(JSON.stringify({ type: "peer_disconnected" }));
    }
    if (!room.parent && !room.child) rooms.delete(myInfo.pairCode);
    console.log(`[${new Date().toISOString()}] ${myInfo.role} disconnected pair=${myInfo.pairCode}`);
  });

  ws.on("error", (err) => console.error("ws error:", err.message));
});

const PORT = process.env.PORT || 3000;
server.listen(PORT, () => {
  console.log(`GuardianEye relay running on port ${PORT}`);
  console.log(`WebSocket: ws://0.0.0.0:${PORT}/api/ws`);
});
