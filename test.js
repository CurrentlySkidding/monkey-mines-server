// Server self-test: runs server.js as a child process (twice, to prove accounts survive a restart) against a tiny
// fixture level, then plays the protocol: accounts + tokens, rooms + relay, movement / ore / cart / monster
// validation, owner claim, rank permissions, kick, ban (account + device, temp + perm), rate limit.
const { spawn } = require("child_process");
const fs = require("fs");
const os = require("os");
const path = require("path");
const assert = require("assert");
const WebSocket = require("ws");

const TMP = fs.mkdtempSync(path.join(os.tmpdir(), "mm-test-"));
const LV = {
  sig: "testsig",
  quota: 200,
  ores: [[1, 1, 0, 100], [2, 1, 0, 100], [60, 1, 0, 500]],
  carts: [[101, -299, 0], [160, -299, 0]],
  spawns: { lobby: [0, 400, 5.5], cave: [0, 1, 0], mall: [100, -299, 0] },
  lobby: { c: [0, 400, 0], h: [9, 3.2, 9] },
};
fs.writeFileSync(path.join(TMP, "levels.json"), JSON.stringify(LV));
const ENV = { ...process.env, PORT: "0", DATA_FILE: path.join(TMP, "data.json"), LEVELS_FILE: path.join(TMP, "levels.json"),
  OWNER_CODE: "TestOwner123", MAX_PER_IP: "100", NEW_ACCOUNTS_PER_IP: "100" };
delete ENV.UPSTASH_REDIS_REST_URL;
delete ENV.UPSTASH_REDIS_REST_TOKEN;
delete ENV.RENDER;

function startServer() {
  return new Promise((res) => {
    const p = spawn(process.execPath, [path.join(__dirname, "server.js")], { env: ENV });
    p.logs = "";
    const eat = (d) => {
      p.logs += d;
      const m = /on port (\d+)/.exec(p.logs);
      if (m && !p.port) res(Object.assign(p, { port: Number(m[1]) }));
    };
    p.stdout.on("data", eat);
    p.stderr.on("data", eat);
  });
}

const wait = (ms) => new Promise((r) => setTimeout(r, ms));
async function until(fn, ms = 2000) {
  const t = Date.now();
  while (Date.now() - t < ms) {
    const v = fn();
    if (v) return v;
    await wait(15);
  }
  return null;
}
const last = (ws, t) => [...ws.inbox].reverse().find((m) => m.t === t);
const count = (ws, t, f = () => true) => ws.inbox.filter((m) => m.t === t && f(m)).length;
const tx = (ws, m) => ws.send(JSON.stringify(m));
let port;

function connect() {
  return new Promise((r) => {
    const ws = new WebSocket("ws://127.0.0.1:" + port);
    ws.inbox = [];
    ws.on("message", (d) => ws.inbox.push(JSON.parse(d)));
    ws.on("open", () => r(ws));
    ws.on("error", () => {});
  });
}

async function login(o = {}) {
  const ws = await connect();
  tx(ws, { t: "hello", v: o.v || LV.sig, name: "name" in o ? o.name : "monke", color: "ff0000", acct: o.acct || "", token: o.token || "", dev: o.dev || "" });
  await until(() => last(ws, "welcome") || last(ws, "denied"));
  const a = last(ws, "account");
  ws.acct = a ? a.acct : o.acct;
  ws.token = a ? a.token : o.token;
  ws.me = last(ws, "you");
  ws.sid = (last(ws, "welcome") || {}).id;
  ws.denied = (last(ws, "denied") || {}).why || "";
  return ws;
}
const creds = (ws, extra = {}) => ({ acct: ws.acct, token: ws.token, ...extra });
const st = (ws, sc, h, extra = {}) => tx(ws, { t: "s", sc, h, y: 0, l: [...h, 0, 0, 0, 1], r: [...h, 0, 0, 0, 1], ...extra });
const mod = (ws, op, who, mins) => tx(ws, { t: "mod", op, who, mins });
async function modres(ws, n) {
  await until(() => count(ws, "modres") >= n);
  return ws.inbox.filter((m) => m.t === "modres")[n - 1] || {};
}
const closed = (ws) => until(() => ws.readyState === WebSocket.CLOSED, 2500);

async function main() {
  let srv = await startServer();
  port = srv.port;

  // ---- accounts + token auth
  const a1 = await login({ name: "alice!!" });
  assert.ok(/^[0-9a-f]{12}$/.test(a1.acct) && a1.token.length === 48, "new account id + token issued");
  assert.strictEqual(a1.me.name, "ALICE", "name cleaned");
  assert.strictEqual(a1.me.rank, "player", "starts as player");
  const a = await login(creds(a1, { name: "alice" }));
  assert.ok(!last(a, "account"), "token login reuses the account");
  assert.strictEqual(a.me.acct, a1.acct, "same account id");
  assert.ok(await closed(a1), "old socket of the same account dropped");
  const bad = await login({ acct: a1.acct, token: "nope" });
  assert.strictEqual(bad.denied, "BAD ACCOUNT TOKEN", "wrong token denied");
  const old = await login({ v: "oldbuild" });
  assert.ok(old.denied.startsWith("GAME OUTDATED"), "outdated client denied");
  const rude = await login({ name: "fuuuck" });
  assert.ok(rude.me.name.startsWith("MONKE") && !rude.me.name.includes("FU"), "profanity filtered: " + rude.me.name);
  const leet = await login({ name: "sh1t" });
  assert.ok(leet.me.name.startsWith("MONKE"), "leetspeak profanity filtered");
  rude.close();
  leet.close();

  // ---- rooms + relay (sanitized, ids stamped by the server)
  const b = await login({ name: "bob" });
  assert.strictEqual(last(b, "welcome").room, last(a, "welcome").room, "same public room");
  assert.ok(last(b, "welcome").peers.some((p) => p.name === "ALICE" && p.rank === "player"), "peers listed with rank");
  st(b, "lobby", [0, 401, 0], { evil: "x".repeat(50) });
  const s1 = await until(() => last(a, "s"));
  assert.ok(s1 && s1.id === b.sid && !("evil" in s1), "state relayed, rebuilt from known fields, sender id stamped");
  const sBefore = count(a, "s");
  tx(b, { t: "s", id: 999, sc: "lobby", h: [0, 401, 0], y: 0, l: [0, 401, 0, 0, 0, 0, 1], r: [0, 401, 0, 0, 0, 0, 1] });
  tx(b, { t: "s", sc: "lobby", h: [0, 401, 0], y: 0, l: [9, 401, 0, 0, 0, 0, 1], r: [0, 401, 0, 0, 0, 0, 1] });
  st(b, "lobby", [50, 401, 0]);
  await wait(250);
  assert.strictEqual(count(a, "s"), sBefore, "spoofed id / long arms / leaving the lobby box all rejected");
  tx(a, { t: "code", code: "tex4s" });
  await until(() => last(a, "welcome").room === "code:TEX4S");
  assert.strictEqual(last(a, "welcome").room, "code:TEX4S", "code room");
  tx(a, { t: "hello", name: "alice" });
  await until(() => last(a, "welcome").room.startsWith("pub:"));
  assert.ok(last(a, "welcome").room.startsWith("pub:"), "back to public");

  // ---- runs: movement, ore, quota, carts
  await wait(250);
  st(b, "lobby", [0, 401, 0]);
  await wait(50);
  tx(b, { t: "start", run: `${b.sid}-1`, ids: [b.sid, 424242] });
  const start = await until(() => last(a, "start"));
  assert.deepStrictEqual(start.ids, [b.sid], "start relayed with only real lobby players");
  const run = start.run;
  const sN = () => count(a, "s", (m) => m.sc === run);
  st(b, run, [0, 2, 0]);
  await until(() => sN() === 1);
  assert.strictEqual(sN(), 1, "teleport onto the cave spawn allowed");
  st(b, run, [40, 2, 0]);
  await wait(100);
  assert.strictEqual(sN(), 1, "teleport across the cave rejected");
  st(b, run, [1.2, 2, 0]);
  await until(() => sN() === 2);
  assert.strictEqual(sN(), 2, "normal step accepted (anchor kept at the last good spot)");
  tx(b, { t: "ore", run, i: 2 });
  tx(b, { t: "cart", run, i: 0 });
  await wait(100);
  assert.strictEqual(count(a, "ore") + count(a, "cart"), 0, "far ore and cart-before-quota rejected");
  tx(b, { t: "ore", run, i: 0 });
  tx(b, { t: "ore", run, i: 0 });
  tx(b, { t: "ore", run, i: 1 });
  await until(() => count(a, "ore") === 2);
  await wait(100);
  assert.deepStrictEqual(a.inbox.filter((m) => m.t === "ore").map((m) => m.i), [0, 1], "near ores relayed once each");
  st(b, run, [100, -298, 0]);
  await until(() => sN() === 3);
  assert.strictEqual(sN(), 3, "teleport to the mall spawn allowed");
  tx(b, { t: "cart", run, i: 1 });
  tx(b, { t: "cart", run, i: 0 });
  await until(() => count(a, "cart") === 1);
  await wait(100);
  assert.deepStrictEqual(a.inbox.filter((m) => m.t === "cart").map((m) => m.i), [0], "quota met -> near cart ok, far cart rejected");
  tx(a, { t: "ore", run, i: 0 });
  tx(a, { t: "caught", run });
  await wait(100);
  assert.strictEqual(count(b, "ore") + count(b, "caught"), 0, "run events from a player outside the run rejected");

  // ---- only the run's host sends monster state
  const d = await login({ name: "dave" });
  st(d, "lobby", [1, 401, 0]);
  st(b, "lobby", [0, 401, 0]);
  await wait(100);
  tx(b, { t: "start", run: `${b.sid}-2`, ids: [b.sid, d.sid] });
  await until(() => last(d, "start") && last(d, "start").run === `${b.sid}-2`);
  const run2 = `${b.sid}-2`;
  st(b, run2, [0, 2, 0]);
  st(d, run2, [0.5, 2, 0]);
  await wait(100);
  const mon = { t: "m", run: run2, k: 0, lv: "cave", p: [5, 1, 5], yw: 0.5, md: "chase", a: true };
  tx(d, mon);
  tx(b, { ...mon, extra: 1 });
  await until(() => last(d, "m"));
  await wait(100);
  assert.ok(last(d, "m") && last(d, "m").id === b.sid && !("extra" in last(d, "m")), "host's monster state relayed");
  assert.ok(!a.inbox.some((m) => m.t === "m" && m.id === d.sid), "non-host monster state dropped");

  // ---- owner claim + ranks
  tx(a, { t: "claim", code: "wrongcode1" });
  assert.strictEqual((await modres(a, 1)).ok, false, "wrong owner code refused");
  await wait(2100);
  tx(a, { t: "claim", code: "testowner123" });
  assert.strictEqual((await modres(a, 2)).ok, true, "owner code accepted (case-insensitive)");
  await until(() => last(a, "you").rank === "owner");
  assert.strictEqual(last(a, "you").rank, "owner", "server says owner");
  assert.ok(await until(() => b.inbox.some((m) => m.t === "look" && m.id === a.sid && m.rank === "owner")), "room sees the OWNER tag");
  // owners skip the movement check (mod menu: speed boost / pull mod)
  const far = [500, 400.6, 500];
  tx(a, { t: "s", sc: "lobby", h: far, y: 0, l: [...far, 0, 0, 0, 1], r: [...far, 0, 0, 0, 1] });
  assert.ok(await until(() => b.inbox.some((m) => m.t === "s" && m.id === a.sid && m.h[0] === 500)), "owner moves freely");
  await wait(2100);
  tx(b, { t: "claim", code: "testowner123" });
  assert.ok(/already used/.test((await modres(b, 1)).msg), "claim code is one-time");
  mod(b, "kick", "#" + a.sid);
  assert.strictEqual((await modres(b, 2)).msg, "not allowed", "player can't moderate");
  tx(b, { t: "players" });
  await wait(100);
  assert.ok(!last(b, "players"), "player can't list players");
  mod(a, "admin", "#" + b.sid);
  assert.strictEqual((await modres(a, 3)).ok, true, "owner gives admin");
  await until(() => last(b, "you").rank === "admin");
  assert.strictEqual(last(b, "you").rank, "admin", "admin rank arrives");
  mod(b, "admin", "#" + d.sid);
  assert.ok(/only the owner/.test((await modres(b, 3)).msg), "admin can't give admin");
  mod(b, "kick", "ALICE");
  assert.ok(/can't kick/.test((await modres(b, 4)).msg), "admin can't kick the owner");
  mod(b, "unadmin", "#" + b.sid);
  assert.ok(/only the owner|can't/.test((await modres(b, 5)).msg), "admin can't change own rank");
  tx(b, { t: "players" });
  const pl = await until(() => last(b, "players"));
  assert.ok(pl && pl.list.some((p) => p.name === "DAVE" && p.acct === d.acct), "admin lists players");
  mod(b, "kick", "dave");
  assert.strictEqual((await modres(b, 6)).ok, true, "admin kicks a player");
  assert.ok(await closed(d), "kicked socket closed");
  assert.ok(/KICKED by BOB/.test((last(d, "kicked") || {}).why), "kick reason sent " + JSON.stringify(d.inbox.slice(-3)));
  const d2 = await login(creds(d));
  assert.ok(d2.denied.startsWith("KICKED"), "kicked player can't rejoin right away");
  mod(b, "mute", d.acct);
  assert.strictEqual((await modres(b, 7)).ok, true, "mute by account id (offline)");

  // ---- bans: account + device, permanent + temporary, unban
  const e = await login({ name: "eve", dev: "deviceE123" });
  mod(a, "ban", "eve");
  assert.strictEqual((await modres(a, 4)).ok, true, "owner bans");
  assert.ok(await closed(e), "banned socket closed");
  const e2 = await login(creds(e, { dev: "deviceE123" }));
  assert.strictEqual(e2.denied, "BANNED permanently", "banned account denied");
  const e3 = await login({ name: "notEve", dev: "deviceE123" });
  assert.strictEqual(e3.denied, "BANNED permanently", "new account on a banned device denied");
  tx(a, { t: "bans" });
  const bl = await until(() => last(a, "bans"));
  assert.ok(bl && bl.list.some((x) => x.acct === e.acct && x.until === 0), "ban list");
  mod(a, "unban", "eve");
  assert.strictEqual((await modres(a, 5)).ok, true, "unban by name of an offline banned player");
  const e4 = await login(creds(e, { dev: "deviceE123" }));
  assert.ok(e4.me && !e4.denied, "unbanned player gets back in");
  mod(a, "ban", "#" + e4.sid, 0.01);
  await modres(a, 6);
  assert.ok(await closed(e4), "temp-banned socket closed");
  const e5 = await login(creds(e, { dev: "deviceE123" }));
  assert.ok(e5.denied.startsWith("BANNED until"), "temp ban denied");
  await wait(800);
  const e6 = await login(creds(e, { dev: "deviceE123" }));
  assert.ok(e6.me && !e6.denied, "temp ban expired");
  mod(a, "mute", "#" + e6.sid);
  await modres(a, 7);
  assert.ok(await until(() => last(e6, "you").muted), "mute arrives");
  tx(e6, { t: "look", name: "renamed", color: "00ff00" });
  await wait(100);
  assert.ok(!a.inbox.some((m) => m.t === "look" && m.name === "RENAMED"), "muted player can't rename");

  // ---- rate limit
  const f = await login({ name: "flood" });
  for (let i = 0; i < 400; i++) tx(f, { t: "look", name: "flood", color: "00ff00" });
  assert.ok(await closed(f), "flooding socket kicked");
  assert.ok(/message flood/.test((last(f, "kicked") || {}).why), "kick reason: flood");
  assert.ok(/ANTICHEAT KICK/.test(srv.logs), "violation kick logged");

  // ---- persistence across a restart
  const keep = { a: creds(a), b: creds(b), d: creds(d), e: creds(e, { dev: "deviceE123" }) };
  srv.kill();
  await wait(300);
  srv = await startServer();
  port = srv.port;
  const ra = await login({ ...keep.a, name: "" }); // no name sent: the stored one is used
  assert.strictEqual(ra.me.rank, "owner", "owner rank survives a restart");
  assert.strictEqual(ra.me.name, "ALICE", "name survives a restart");
  const rb = await login(keep.b);
  assert.strictEqual(rb.me.rank, "admin", "admin rank survives a restart");
  const rd = await login(keep.d);
  assert.ok(rd.denied.startsWith("KICKED"), "a kick's 1-minute lockout survives a restart");
  const re = await login({ ...keep.e, name: "newname" });
  assert.ok(re.me.muted && re.me.name !== "NEWNAME", "mute survives a restart (muted players can't rename)");
  srv.kill();
  console.log("SERVER TESTS PASS");
  process.exit(0);
}

main().catch((e) => {
  console.log("SERVER TEST FAIL:", e.message);
  process.exit(1);
});
setTimeout(() => {
  console.log("SERVER TEST TIMEOUT");
  process.exit(1);
}, 60000);
