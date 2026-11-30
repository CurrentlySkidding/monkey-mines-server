// Monkey Mines lobby + relay server, with accounts, ranks, moderation and anti-cheat.
//
// Players connect over WebSocket and say hello {name, color, acct, token, dev, v}. A first-time player gets a
// random account id + secret token (the game saves both in user://account.cfg); later connects must show the
// token. Accounts (name, colour, rank, ban, mute) persist in Upstash Redis when UPSTASH_REDIS_REST_URL/_TOKEN
// are set, otherwise in a local JSON file (dev/tests; on Render that file is wiped on every restart).
//
// Rooms: a public room (max ROOM_MAX) or a private room by join code. Game traffic (s/start/ore/cart/caught/m)
// is validated, rebuilt from known fields only and relayed to the room with the sender's id. The game clients
// still decide circle groups (lowest id leads) and the lowest-id player of a run hosts the monsters.
// The server checks everything a cheater could fake: movement speed/teleports, ore and cart reach, quota,
// who may send monster state, message rate and size. Violations add points; too many = kick (logged).
//
// Ranks: owner > admin > player. OWNER_CODE (env) is a one-time owner claim code ("claim <code>" in the game's
// terminal). Owner/admin can kick, ban (temp/perm, by account + device), unban, mute; only the owner gives admin.
const http = require("http");
const crypto = require("crypto");
const fs = require("fs");
const path = require("path");
const { WebSocketServer } = require("ws");

const PORT = process.env.PORT || 8787;
const ROOM_MAX = 8;
const MAX_MSG = 4096; // bytes; state packets are ~300
const RATE = 60; // messages/s per socket (a run host sends ~35/s: 15 state + 2 monsters x 10)
const BURST = 120;
const KICK_AT = 20; // violation points; one point decays every 5 s
const MAX_V = 16; // m/s sideways or up: player max 6.5 + flings ~8 + margin
const MAX_FALL = 45; // m/s down (gravity has no terminal velocity in the game)
const SLACK = 1.5; // m of network jitter per packet
const ARM = 2.0; // head-to-hand distance limit (m)
const REACH = 3.0; // head to ore / cart when claiming it (arm + one packet of latency)
const SPAWN_R = 3.0; // teleports are only allowed onto a spawn point (respawn after a catch, next level)
const KICK_OUT = 60000; // a kicked account can't rejoin for a minute
const MAX_PER_IP = Number(process.env.MAX_PER_IP || 16);
const NEW_PER_IP = Number(process.env.NEW_ACCOUNTS_PER_IP || 10); // new accounts per IP per hour
const RANKS = { player: 0, admin: 1, owner: 2 };
// level geometry exported by the game (main.gd --dump-levels); `sig` must match the client's build
const LEVELS = JSON.parse(fs.readFileSync(process.env.LEVELS_FILE || path.join(__dirname, "levels.json"), "utf8"));

// ------------------------------------------------------------------ storage
function makeStore() {
  const url = process.env.UPSTASH_REDIS_REST_URL;
  const tok = process.env.UPSTASH_REDIS_REST_TOKEN;
  if (url && tok) {
    const cmd = async (...args) => {
      const r = await fetch(url, { method: "POST", headers: { Authorization: "Bearer " + tok }, body: JSON.stringify(args) });
      const j = await r.json();
      if (j.error) throw new Error(j.error);
      return j.result;
    };
    const all = async (key) => {
      const flat = (await cmd("HGETALL", key)) || [];
      const m = new Map();
      for (let i = 0; i < flat.length; i += 2) m.set(flat[i], JSON.parse(flat[i + 1]));
      return m;
    };
    return {
      kind: "upstash",
      load: async () => ({ acct: await all("mm:acct"), dban: await all("mm:dban") }),
      put: (key, id, v) =>
        (v ? cmd("HSET", key, id, JSON.stringify(v)) : cmd("HDEL", key, id)).catch((e) => console.log("STORE ERROR " + e.message)),
    };
  }
  const file = process.env.DATA_FILE || path.join(__dirname, "data.json");
  let db = {};
  return {
    kind: "local file (NOT persistent on Render - set UPSTASH_REDIS_REST_URL/_TOKEN)",
    load: async () => {
      try {
        db = JSON.parse(fs.readFileSync(file, "utf8"));
      } catch {
        db = {};
      }
      return { acct: new Map(Object.entries(db["mm:acct"] || {})), dban: new Map(Object.entries(db["mm:dban"] || {})) };
    },
    put: async (key, id, v) => {
      db[key] = db[key] || {};
      if (v) db[key][id] = v;
      else delete db[key][id];
      fs.writeFileSync(file, JSON.stringify(db));
    },
  };
}

const store = makeStore();
let accounts = new Map(); // account id -> {id, th (token hash), name, color, rank, ban?, mute?, dev?, claim?, kicks?}
let dbans = new Map(); // device hash -> {until, acct, by}
const save = (a) => store.put("mm:acct", a.id, a);
const lookDirty = new Set(); // name/colour edits arrive per keystroke: write them every 2 s
setInterval(() => {
  for (const a of lookDirty) save(a);
  lookDirty.clear();
}, 2000);

// ------------------------------------------------------------------ helpers
const now = () => Date.now();
const sha = (s) => crypto.createHash("sha256").update(String(s)).digest("hex");
const safeEq = (a, b) => a.length === b.length && crypto.timingSafeEqual(Buffer.from(a), Buffer.from(b));
const num = (v) => (typeof v === "number" && Number.isFinite(v) && Math.abs(v) < 1e5 ? v : null);
const vec = (v, n) => (Array.isArray(v) && v.length === n && v.every((x) => num(x) !== null) ? v : null);
const dist = (a, b) => Math.hypot(a[0] - b[0], a[1] - b[1], a[2] - b[2]);
const cleanCode = (s) => String(s || "").toUpperCase().replace(/[^A-Z0-9]/g, "").slice(0, 8);
const cleanColor = (s) => (/^[0-9a-f]{6}$/i.test(String(s || "")) ? String(s).toLowerCase() : "");
const BAD = ["FUCK", "SHIT", "BITCH", "CUNT", "DICK", "COCK", "PUSSY", "NIGG", "NIGA", "NIGER", "FAG", "RAPE", "PORN",
  "SEX", "NAZI", "HITLER", "KYS", "WHORE", "SLUT", "RETARD", "PENIS", "VAGINA", "TWAT", "WANK", "JIZZ", "BOOB", "KKK"];

function cleanName(s) {
  const n = String(s || "").toUpperCase().replace(/[^A-Z0-9]/g, "").slice(0, 10);
  const flat = n.replace(/0/g, "O").replace(/1/g, "I").replace(/3/g, "E").replace(/4/g, "A").replace(/5/g, "S")
    .replace(/7/g, "T").replace(/8/g, "B");
  const squeezed = flat.replace(/(.)\1+/g, "$1"); // FUUUCK -> FUCK
  const sq = (w) => w.replace(/(.)\1+/g, "$1");
  // squeezed match only for words still >= 4 letters squeezed (BOOB -> BOB would ban "BOB", KKK -> K every K)
  const bad = flat === "ASS" || BAD.some((w) => flat.includes(w) || (sq(w).length >= 4 && squeezed.includes(sq(w))));
  return bad ? "MONKE" + (100 + crypto.randomInt(900)) : n;
}

function send(c, msg) {
  if (c.readyState === 1) c.send(typeof msg === "string" ? msg : JSON.stringify(msg));
}

function log(...a) {
  console.log(new Date().toISOString(), ...a);
}

const who = (c) => (c.acct ? `${c.acct.name}(${c.acct.id})` : `#${c.id}`);

// Violation points: rejected messages cost points, which decay over time. `key` = at most one strike per 0.5 s
// for that reason, so a legit player who desyncs once isn't kicked before the speed allowance catches up.
function strike(c, pts, why, key) {
  const t = now();
  if (key) {
    if ((c.cool[key] || 0) > t) return;
    c.cool[key] = t + 500;
  }
  c.vio = Math.max(0, c.vio - (t - c.vioT) / 5000) + pts;
  c.vioT = t;
  if (!c.logged.has(why)) {
    c.logged.add(why);
    log("VIOLATION", who(c), why);
  }
  if (c.vio >= KICK_AT && !c.gone) {
    log("ANTICHEAT KICK", who(c), why);
    if (c.acct) {
      c.acct.kicks = (c.acct.kicks || 0) + 1;
      save(c.acct);
    }
    drop(c, "kicked", "KICKED: " + why);
  }
}

function drop(c, t, why) {
  c.gone = true;
  send(c, { t, why });
  leave(c);
  c.close(4000, t);
  setTimeout(() => c.terminate(), 1000);
}

// ------------------------------------------------------------------ rooms
const rooms = new Map(); // room name -> Set(client)
const runs = new Map(); // run id -> {id, ids, level, money, ores:Set, carts:Set}
let nextId = 1;

function roomFor(code) {
  if (code) return "code:" + code;
  for (const [name, set] of rooms) if (name.startsWith("pub:") && set.size < ROOM_MAX) return name;
  let n = 1;
  while (rooms.has("pub:" + n)) n++;
  return "pub:" + n;
}

function broadcast(room, msg, except) {
  const set = rooms.get(room);
  if (!set) return;
  const s = JSON.stringify(msg);
  for (const c of set) if (c !== except) send(c, s);
}

const info = (c) => ({ id: c.id, name: c.acct.name, color: c.acct.color, rank: c.acct.rank });

function leave(c) {
  const set = rooms.get(c.room);
  if (!set) return;
  set.delete(c);
  broadcast(c.room, { t: "left", id: c.id });
  if (set.size === 0) rooms.delete(c.room);
  c.room = null;
  c.run = null;
  c.scene = null;
  c.h = null;
}

function join(c, code) {
  if (c.room) leave(c);
  const name = roomFor(code);
  if (!rooms.has(name)) rooms.set(name, new Set());
  const set = rooms.get(name);
  if (code && set.size >= ROOM_MAX) return send(c, { t: "full", code });
  set.add(c);
  c.room = name;
  send(c, { t: "welcome", id: c.id, room: name, peers: [...set].filter((p) => p !== c).map(info) });
  broadcast(name, { t: "joined", ...info(c) }, c);
}

function sweepRuns() {
  const live = new Set();
  for (const c of wss.clients) if (c.run) live.add(c.run);
  for (const id of runs.keys()) if (!live.has(id)) runs.delete(id);
}

// the run's host = lowest id of its players still in the room (same rule as main.gd is_host())
function isHost(c, run) {
  const set = rooms.get(c.room) || new Set();
  for (const id of run.ids) for (const p of set) if (p.id === id) return p === c;
  return false;
}

// ------------------------------------------------------------------ accounts
function banText(a, dev) {
  const t = now();
  if (a.ban && a.ban.until && a.ban.until < t) {
    delete a.ban;
    save(a);
  }
  const d = dev && dbans.get(dev);
  if (d && d.until && d.until < t) {
    dbans.delete(dev);
    store.put("mm:dban", dev, null);
  }
  const b = a.ban || (dev && dbans.get(dev));
  if (!b) return "";
  return b.until ? "BANNED until " + new Date(b.until).toISOString().slice(0, 16).replace("T", " ") + " UTC" : "BANNED permanently";
}

const newAccts = new Map(); // ip -> [timestamps]
function allowNew(ip) {
  const t = now();
  const list = (newAccts.get(ip) || []).filter((x) => x > t - 3600000);
  if (list.length >= NEW_PER_IP) return false;
  list.push(t);
  newAccts.set(ip, list);
  return true;
}

function hello(c, m) {
  if (String(m.v || "") !== LEVELS.sig) return drop(c, "denied", "GAME OUTDATED - update Monkey Mines");
  const dev = /^[0-9a-zA-Z]{6,64}$/.test(String(m.dev || "")) ? sha("dev:" + m.dev).slice(0, 24) : "";
  let a = accounts.get(String(m.acct || ""));
  if (a && !(typeof m.token === "string" && safeEq(a.th, sha(m.token)))) {
    log("BAD TOKEN", a.id, c.ip);
    return drop(c, "denied", "BAD ACCOUNT TOKEN");
  }
  if (!a) {
    // first visit (or an id this server doesn't know): issue a new account
    if (!allowNew(c.ip)) return drop(c, "denied", "TOO MANY NEW ACCOUNTS - try later");
    const token = crypto.randomBytes(24).toString("hex");
    a = { id: crypto.randomBytes(6).toString("hex"), th: sha(token), name: "MONKE", color: "9e663d", rank: "player", created: now() };
    accounts.set(a.id, a);
    send(c, { t: "account", acct: a.id, token });
  }
  const ban = banText(a, dev);
  if (ban) return drop(c, "denied", ban);
  if ((a.kickedUntil || 0) > now()) return drop(c, "denied", "KICKED - wait a minute");
  if (dev) a.dev = dev;
  if (!a.mute) a.name = cleanName(m.name) || a.name;
  a.color = cleanColor(m.color) || a.color;
  a.seen = now();
  save(a);
  for (const o of wss.clients) if (o !== c && o.acct === a) drop(o, "kicked", "LOGGED IN ELSEWHERE"); // stale socket of the same player
  c.acct = a;
  c.dev = dev;
  you(c);
  join(c, null);
}

function you(c) {
  const a = c.acct;
  send(c, { t: "you", acct: a.id, rank: a.rank, name: a.name, color: a.color, muted: !!a.mute });
}

// a rank/mute change: tell the player and everyone in their room (rank tags)
function refresh(a) {
  for (const c of wss.clients)
    if (c.acct === a) {
      you(c);
      if (c.room) broadcast(c.room, { t: "look", ...info(c) }, c);
    }
}

function setLook(c, m, tell) {
  const a = c.acct;
  const n = a.mute ? "" : cleanName(m.name);
  const col = cleanColor(m.color);
  if ((!n || n === a.name) && (!col || col === a.color)) return;
  a.name = n || a.name;
  a.color = col || a.color;
  lookDirty.add(a);
  if (tell && c.room) broadcast(c.room, { t: "look", ...info(c) }, c);
}

// ------------------------------------------------------------------ game traffic
function inLobby(h) {
  const { c, h: half } = LEVELS.lobby;
  return Math.abs(h[0] - c[0]) <= half[0] + 1 && Math.abs(h[2] - c[2]) <= half[2] + 1 && h[1] >= c[1] - 2 && h[1] <= c[1] + half[1] * 2 + 2;
}

function okMove(c, sc, h, t) {
  if (sc === "lobby") return inLobby(h); // the lobby is a closed room with nothing to gain: just stay inside it
  if (c.h && c.scene === sc) {
    const dt = (t - c.ht) / 1000;
    const flat = Math.hypot(h[0] - c.h[0], h[2] - c.h[2]);
    const dy = h[1] - c.h[1];
    if (flat <= MAX_V * dt + SLACK && dy <= MAX_V * dt + SLACK && -dy <= MAX_FALL * dt + SLACK) return true;
  }
  return Object.values(LEVELS.spawns).some((s) => dist(h, s) <= SPAWN_R);
}

// Staff (admins + owner) run the mod menu (speed boost, pull mod, complete level): they skip movement and reach checks.
const isStaff = (c) => c.acct && RANKS[c.acct.rank] >= RANKS.admin;

function onState(c, m) {
  const sc = typeof m.sc === "string" ? m.sc : "";
  const h = vec(m.h, 3);
  const l = vec(m.l, 7);
  const r = vec(m.r, 7);
  const y = num(m.y);
  if (!h || !l || !r || y === null) return strike(c, 2, "bad state packet");
  if (sc !== "lobby" && (!c.run || sc !== c.run)) return strike(c, 2, "state for a run you're not in", "scene");
  if (dist(h, l) > ARM || dist(h, r) > ARM) return strike(c, 1, "hands too far from head", "arms");
  const t = now();
  // rejected movement keeps the last good position as the anchor, so a teleport can't be "walked off"
  if (!isStaff(c) && !okMove(c, sc, h, t)) return strike(c, 1, "impossible movement", "move");
  c.scene = sc;
  c.h = h;
  c.ht = t;
  broadcast(c.room, { t: "s", id: c.id, sc, h, y, l, r }, c);
}

function onStart(c, m) {
  const run = String(m.run || "");
  if (!new RegExp("^" + c.id + "-\\d{1,6}$").test(run) || !Array.isArray(m.ids)) return strike(c, 3, "bad start");
  if (c.scene !== "lobby") return strike(c, 2, "start outside the lobby");
  const ids = [...new Set(m.ids)].filter(Number.isInteger).sort((a, b) => a - b);
  if (ids[0] !== c.id || ids.length > 4) return strike(c, 3, "bad start group");
  // only players really standing in the lobby come along (the clients ignore a start when not in the lobby)
  const members = [...rooms.get(c.room)].filter((p) => ids.includes(p.id) && (p === c || p.scene === "lobby"));
  runs.set(run, { id: run, ids: members.map((p) => p.id), level: "cave", money: 0, ores: new Set(), carts: new Set() });
  for (const p of members) p.run = run;
  sweepRuns();
  broadcast(c.room, { t: "start", id: c.id, run, ids: members.map((p) => p.id) }, c);
}

function myRun(c, m, what) {
  const run = runs.get(c.run);
  if (!run || m.run !== c.run || c.scene !== c.run) {
    strike(c, 2, what + " outside your run");
    return null;
  }
  return run;
}

function onOre(c, m) {
  const run = myRun(c, m, "ore");
  if (!run) return;
  const i = m.i;
  if (!Number.isInteger(i) || i < 0 || i >= LEVELS.ores.length) return strike(c, 3, "bad ore index");
  if (run.level !== "cave" || run.ores.has(i)) return; // a teammate got it first / quota already met: harmless race
  const o = LEVELS.ores[i];
  if (!isStaff(c) && (!c.h || dist(c.h, o) > REACH)) return strike(c, 3, "ore mined from far away");
  run.ores.add(i);
  run.money += o[3]; // money is the server's sum of real ore values, never a client number
  if (run.money >= LEVELS.quota) run.level = "mall";
  broadcast(c.room, { t: "ore", id: c.id, run: run.id, i }, c);
}

function onCart(c, m) {
  const run = myRun(c, m, "cart");
  if (!run) return;
  const i = m.i;
  if (!Number.isInteger(i) || i < 0 || i >= LEVELS.carts.length) return strike(c, 3, "bad cart index");
  if (run.level !== "mall") return strike(c, 3, "cart before the quota was met");
  if (run.carts.has(i)) return;
  if (!isStaff(c) && (!c.h || dist(c.h, LEVELS.carts[i]) > REACH)) return strike(c, 3, "cart touched from far away");
  run.carts.add(i);
  broadcast(c.room, { t: "cart", id: c.id, run: run.id, i }, c);
}

function onCaught(c, m) {
  const run = myRun(c, m, "caught");
  if (!run) return;
  const t = now();
  if (t - (c.caughtT || 0) < 2000) return; // one catch takes ~2 s of scare screen
  c.caughtT = t;
  broadcast(c.room, { t: "caught", id: c.id, run: run.id }, c);
}

function onMonster(c, m) {
  const run = myRun(c, m, "monster");
  if (!run || !isHost(c, run)) return; // only the run's host moves monsters (non-host = stale view, just drop)
  const p = vec(m.p, 3);
  const yw = num(m.yw);
  if (!p || yw === null || !Number.isInteger(m.k) || m.k < 0 || m.k > 3 || !["cave", "mall"].includes(m.lv) ||
      !/^[a-z]{1,12}$/.test(String(m.md)) || typeof m.a !== "boolean") return strike(c, 2, "bad monster packet");
  broadcast(c.room, { t: "m", id: c.id, run: run.id, k: m.k, lv: m.lv, p, yw, md: m.md, a: m.a }, c);
}

// ------------------------------------------------------------------ ranks + moderation
let claimT = 0;
function onClaim(c, m) {
  const norm = (s) => String(s || "").toLowerCase().replace(/[^a-z0-9]/g, "");
  const want = norm(process.env.OWNER_CODE);
  if (want.length < 8) return reply(c, false, "owner claim is off (server has no OWNER_CODE)");
  const t = now();
  if (t < claimT) return reply(c, false, "slow down");
  claimT = t + 2000; // global: brute force gets one guess per 2 s
  if (!safeEq(sha(norm(m.code)), sha(want))) {
    strike(c, 4, "wrong owner code");
    return reply(c, false, "wrong code");
  }
  const used = sha("claim:" + want);
  for (const a of accounts.values()) if (a.rank === "owner" && a.claim === used) return reply(c, false, "code already used - set a new OWNER_CODE to move ownership");
  for (const a of accounts.values())
    if (a.rank === "owner") {
      a.rank = "player";
      save(a);
      refresh(a);
    }
  c.acct.rank = "owner";
  c.acct.claim = used;
  save(c.acct);
  refresh(c.acct);
  log("OWNER CLAIMED", who(c));
  reply(c, true, "you are the OWNER");
}

function reply(c, ok, msg) {
  send(c, { t: "modres", ok, msg });
}

// "#12" = online player by session id, 12 hex chars = account id, else a name (online first; offline for unban)
function findTarget(q, offline) {
  q = String(q || "").trim();
  if (/^#\d+$/.test(q)) {
    for (const c of wss.clients) if (c.acct && c.id === Number(q.slice(1))) return c.acct;
    return "no player " + q;
  }
  if (/^[0-9a-f]{12}$/.test(q) && accounts.has(q)) return accounts.get(q);
  const n = q.toUpperCase();
  const online = [...new Set([...wss.clients].filter((c) => c.acct && c.acct.name === n).map((c) => c.acct))];
  let list = online;
  if (!list.length && offline) list = [...accounts.values()].filter((a) => a.name === n && a.ban);
  if (list.length > 1) return `${list.length} players named ${n} - use #id from 'who'`;
  return list[0] || "no player named " + n;
}

function onMod(c, m) {
  const me = c.acct;
  const op = String(m.op || "");
  if (RANKS[me.rank] < RANKS.admin) {
    strike(c, 2, "moderation without rank");
    return reply(c, false, "not allowed");
  }
  const a = findTarget(m.who, op === "unban");
  if (typeof a === "string") return reply(c, false, a);
  if (op !== "unban" && RANKS[a.rank] >= RANKS[me.rank]) return reply(c, false, `can't ${op} ${a.name}: rank ${a.rank}`);
  const mins = Math.max(0, Math.min(525600, Number(m.mins) || 0));
  switch (op) {
    case "kick":
      a.kickedUntil = now() + KICK_OUT;
      for (const o of wss.clients) if (o.acct === a) drop(o, "kicked", "KICKED by " + me.name);
      break;
    case "ban": {
      a.ban = { until: mins ? now() + mins * 60000 : 0, by: me.id, at: now() };
      save(a);
      const devs = new Set([a.dev, ...[...wss.clients].filter((o) => o.acct === a).map((o) => o.dev)].filter(Boolean));
      for (const d of devs) {
        dbans.set(d, { ...a.ban, acct: a.id });
        store.put("mm:dban", d, dbans.get(d));
      }
      for (const o of wss.clients) if (o.acct === a) drop(o, "denied", banText(a, ""));
      break;
    }
    case "unban":
      delete a.ban;
      save(a);
      for (const [d, b] of dbans)
        if (b.acct === a.id) {
          dbans.delete(d);
          store.put("mm:dban", d, null);
        }
      break;
    case "mute":
    case "unmute":
      a.mute = op === "mute";
      save(a);
      refresh(a);
      break;
    case "admin":
    case "unadmin":
      if (me.rank !== "owner") return reply(c, false, "only the owner can change admins");
      a.rank = op === "admin" ? "admin" : "player";
      save(a);
      refresh(a);
      break;
    default:
      return reply(c, false, "unknown command " + op.slice(0, 12));
  }
  log("MOD", who(c), op, `${a.name}(${a.id})`, op === "ban" ? (mins ? mins + " min" : "permanent") : "");
  reply(c, true, `${op} ${a.name}: done`);
}

function onPlayers(c) {
  if (RANKS[c.acct.rank] < RANKS.admin) return strike(c, 2, "player list without rank");
  const list = [...wss.clients].filter((o) => o.acct && !o.gone).map((o) => ({ ...info(o), acct: o.acct.id, room: o.room || "",
    muted: !!o.acct.mute, kicks: o.acct.kicks || 0 }));
  send(c, { t: "players", list: list.slice(0, 64) });
}

function onBans(c) {
  if (RANKS[c.acct.rank] < RANKS.admin) return strike(c, 2, "ban list without rank");
  const list = [...accounts.values()].filter((a) => a.ban && banText(a, "")).map((a) => ({ acct: a.id, name: a.name, until: a.ban.until }));
  send(c, { t: "bans", list: list.slice(0, 64) });
}

const HANDLERS = {
  hello: (c, m) => { setLook(c, m, false); join(c, null); }, // "go public" re-sends hello
  code: (c, m) => join(c, cleanCode(m.code) || null),
  look: (c, m) => setLook(c, m, true),
  s: onState,
  start: onStart,
  ore: onOre,
  cart: onCart,
  caught: onCaught,
  m: onMonster,
  claim: onClaim,
  mod: onMod,
  players: onPlayers,
  bans: onBans,
};

// ------------------------------------------------------------------ server
const server = http.createServer((req, res) => {
  res.writeHead(200, { "Content-Type": "text/plain" });
  let players = 0;
  for (const set of rooms.values()) players += set.size;
  res.end(`ok - monkey mines server, ${players} players in ${rooms.size} rooms, storage: ${store.kind.split(" (")[0]}\n`);
});

const wss = new WebSocketServer({ server, maxPayload: MAX_MSG });

wss.on("connection", (c, req) => {
  // Render terminates TLS and forwards the scheme: refuse anything that arrived as plain ws://
  if (process.env.RENDER && req.headers["x-forwarded-proto"] && req.headers["x-forwarded-proto"] !== "https") return c.close(1008, "wss only");
  c.ip = String(req.headers["x-forwarded-for"] || req.socket.remoteAddress || "").split(",")[0].trim();
  if ([...wss.clients].filter((o) => o.ip === c.ip).length > MAX_PER_IP) return c.close(1008, "too many connections");
  Object.assign(c, { id: nextId++, room: null, run: null, acct: null, alive: true, tokens: BURST, last: now(), vio: 0, vioT: now(), cool: {}, logged: new Set() });
  setTimeout(() => !c.acct && c.terminate(), 15000); // must log in quickly
  c.on("pong", () => (c.alive = true));
  c.on("message", (data, binary) => {
    if (c.gone) return;
    const t = now();
    c.tokens = Math.min(BURST, c.tokens + ((t - c.last) * RATE) / 1000);
    c.last = t;
    if (c.tokens < 1) return strike(c, 1, "message flood");
    c.tokens--;
    if (binary) return strike(c, 2, "binary message");
    let m;
    try {
      m = JSON.parse(data);
    } catch {
      return strike(c, 2, "bad json");
    }
    if (!m || typeof m !== "object" || Array.isArray(m) || typeof m.t !== "string") return strike(c, 2, "bad message");
    if ("id" in m) return strike(c, 5, "spoofed sender id"); // the server stamps ids; clients never send one
    if (!c.acct) return m.t === "hello" ? hello(c, m) : strike(c, 2, "not logged in");
    const h = Object.hasOwn(HANDLERS, m.t) ? HANDLERS[m.t] : null;
    if (!h) return strike(c, 1, "unknown message " + m.t.slice(0, 12));
    h(c, m);
  });
  c.on("close", () => {
    leave(c);
    sweepRuns();
  });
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

process.on("SIGTERM", async () => {
  for (const a of lookDirty) await save(a);
  process.exit(0);
});

(async () => {
  for (;;) {
    try {
      ({ acct: accounts, dban: dbans } = await store.load());
      break;
    } catch (e) {
      log("STORE LOAD FAILED, retrying in 5 s:", e.message); // never start with an empty db: ranks would be lost
      await new Promise((r) => setTimeout(r, 5000));
    }
  }
  server.listen(PORT, () => log(`monkey mines server on port ${server.address().port}, ${accounts.size} accounts, storage: ${store.kind}`));
})();
module.exports = { server, rooms };
