import { WebSocketServer, WebSocket } from "ws";

const wss = new WebSocketServer({
port: process.env.PORT || 3000,
host: "0.0.0.0"
});

const rooms = new Map();

wss.on("connection", (socket) => {
let currentRoom = null;

socket.on("message", (raw) => {
try {
const data = JSON.parse(raw.toString());

  if (data.type === "join" && typeof data.room === "string") {
    currentRoom = data.room.trim();

    if (!currentRoom) return;

    if (!rooms.has(currentRoom)) {
      rooms.set(currentRoom, new Set());
    }

    const room = rooms.get(currentRoom);

    room.forEach((peer) => {
      if (peer.readyState === WebSocket.OPEN) {
        peer.send(JSON.stringify({ type: "peer-joined" }));
      }
    });

    room.add(socket);
    return;
  }

  if (!currentRoom) return;

  const room = rooms.get(currentRoom);
  if (!room) return;

  room.forEach((peer) => {
    if (peer !== socket && peer.readyState === WebSocket.OPEN) {
      peer.send(JSON.stringify(data));
    }
  });
} catch (error) {
  console.error("Invalid message:", error);
}
});

socket.on("close", () => {
if (!currentRoom) return;

const room = rooms.get(currentRoom);
if (!room) return;

room.delete(socket);

room.forEach((peer) => {
  if (peer.readyState === WebSocket.OPEN) {
    peer.send(JSON.stringify({ type: "peer-left" }));
  }
});

if (room.size === 0) {
  rooms.delete(currentRoom);
}
});
});

console.log("Sahebna server is running");
