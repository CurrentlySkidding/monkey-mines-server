// Monkey Mines lobby + relay server.
// Players connect over WebSocket, say hello {name, color}, and are put in a public room (max ROOM_MAX)
// or a private room by join code. Everything else a client sends is relayed to the rest of its room with
// the sender's id attached; the game clients decide who is in which circle / run (see game/scripts/net.gd).
// Runs on Render's free plan: PORT comes from the environment, GET / answers "ok" for health checks.
const http = require("http");
const { WebSocketServer } = require("ws");

const PORT = process.env.PORT || 8787;
const ROOM_MAX = 8;
const MAX_MSG = 4096; // bytes; state packets are ~300

let nextId = 1;
const rooms = new Map(); // room name -> Set(client)

function roomFor(code) {
  if (code) return "code:" + code;
  for (const [name, set] of rooms) {
    if (name.startsWith("pub:") && set.size < ROOM_MAX) return name;
  }
  let n = 1;
  while (rooms.has("pub:" + n)) n++;
  return "pub:" + n;
}

function send(c, msg) {
  if (c.readyState === 1) c.send(typeof msg === "string" ? msg : JSON.stringify(msg));
}

function broadcast(room, msg, except) {
  const set = rooms.get(room);
  if (!set) return;
  const s = JSON.stringify(msg);
  for (const c of set) if (c !== except) send(c, s);
}

function leave(c) {
  const set = rooms.get(c.room);
  if (!set) return;
  set.delete(c);
  broadcast(c.room, { t: "left", id: c.id });
  if (set.size === 0) rooms.delete(c.room);
  c.room = null;
}

function join(c, code) {
  if (c.room) leave(c);
  const name = roomFor(code);
  if (!rooms.has(name)) rooms.set(name, new Set());
  const set = rooms.get(name);
  if (code && set.size >= ROOM_MAX) return send(c, { t: "full", code });
  set.add(c);
  c.room = name;
  const peers = [...set].filter((p) => p !== c).map((p) => ({ id: p.id, name: p.name, color: p.color }));
  send(c, { t: "welcome", id: c.id, room: name, peers });
  broadcast(name, { t: "joined", id: c.id, name: c.name, color: c.color }, c);
}

function clean(s, n) {
  return String(s || "").toUpperCase().replace(/[^A-Z0-9]/g, "").slice(0, n);
}

const server = http.createServer((req, res) => {
  res.writeHead(200, { "Content-Type": "text/plain" });
  let players = 0;
  for (const set of rooms.values()) players += set.size;
  res.end(`ok - monkey mines server, ${players} players in ${rooms.size} rooms\n`);
});

const wss = new WebSocketServer({ server, maxPayload: MAX_MSG });

wss.on("connection", (c) => {
  c.id = nextId++;
  c.room = null;
  c.name = "MONKE";
  c.color = "9e663d";
  c.alive = true;
  c.on("pong", () => (c.alive = true));
  c.on("message", (data) => {
    let m;
    try {
      m = JSON.parse(data);
    } catch {
      return;
    }
    if (!m || typeof m.t !== "string") return;
    switch (m.t) {
      case "hello":
        // same device reconnecting (app restart / wifi blip): drop its old socket so it can't linger as a ghost
        c.uid = String(m.uid || "").replace(/[^a-zA-Z0-9]/g, "").slice(0, 24);
        if (c.uid) {
          for (const o of wss.clients) if (o !== c && o.uid === c.uid) {
            leave(o);
            o.terminate();
          }
        }
        c.name = clean(m.name, 10) || "MONKE";
        c.color = String(m.color || "9e663d").replace(/[^0-9a-fA-F]/g, "").slice(0, 8);
        join(c, null);
        break;
      case "code": // join (or leave, with an empty code) a private room
        join(c, clean(m.code, 8) || null);
        break;
      case "look": // name/colour changed at the computer
        c.name = clean(m.name, 10) || c.name;
        c.color = String(m.color || c.color).replace(/[^0-9a-fA-F]/g, "").slice(0, 8);
        if (c.room) broadcast(c.room, { t: "look", id: c.id, name: c.name, color: c.color }, c);
        break;
      default: // game traffic: relay to the room
        if (c.room) {
          m.id = c.id;
          broadcast(c.room, m, c);
        }
    }
  });
  c.on("close", () => leave(c));
  c.on("error", () => leave(c));
});

// drop dead connections (headset taken off / wifi lost) so ghosts don't block circles
setInterval(() => {
  for (const c of wss.clients) {
    if (!c.alive) {
      c.terminate();
      continue;
    }
    c.alive = false;
    c.ping();
  }
}, 5000); // a vanished headset is gone within ~10 s

server.listen(PORT, () => console.log("monkey mines server on port " + PORT));
module.exports = { server, rooms };
