// Server self-test: two clients land in the same public room, see each other, relay state, code rooms split.
process.env.PORT = 0;
const assert = require("assert");
const WebSocket = require("ws");
const { server } = require("./server");

function client(port) {
  const ws = new WebSocket("ws://127.0.0.1:" + port);
  ws.inbox = [];
  ws.on("message", (d) => ws.inbox.push(JSON.parse(d)));
  return new Promise((r) => ws.on("open", () => r(ws)));
}
const wait = (ms) => new Promise((r) => setTimeout(r, ms));
const got = (ws, t) => ws.inbox.find((m) => m.t === t);

server.on("listening", async () => {
  const port = server.address().port;
  const a = await client(port);
  const b = await client(port);
  a.send(JSON.stringify({ t: "hello", name: "alice!!", color: "ff0000" }));
  await wait(200);
  b.send(JSON.stringify({ t: "hello", name: "bob", color: "00ff00" }));
  await wait(100);
  assert.strictEqual(got(a, "welcome").room, got(b, "welcome").room, "same public room");
  assert.strictEqual(got(b, "welcome").peers[0].name, "ALICE", "name cleaned + listed");
  assert.ok(got(a, "joined"), "a told about b");
  b.send(JSON.stringify({ t: "s", h: [1, 2, 3] }));
  await wait(200);
  assert.deepStrictEqual(got(a, "s").h, [1, 2, 3], "state relayed");
  assert.strictEqual(got(a, "s").id, got(b, "welcome").id, "sender id attached");
  a.send(JSON.stringify({ t: "code", code: "tex4s" }));
  await wait(200);
  assert.strictEqual(a.inbox.filter((m) => m.t === "welcome").pop().room, "code:TEX4S", "code room");
  assert.ok(got(b, "left"), "b sees a leave the public room");
  // same device id reconnecting kicks the old socket (no ghost of yourself)
  const c1 = await client(port);
  c1.send(JSON.stringify({ t: "hello", name: "dup", uid: "dev42" }));
  await wait(200);
  const c2 = await client(port);
  c2.send(JSON.stringify({ t: "hello", name: "dup", uid: "dev42" }));
  await wait(300);
  assert.strictEqual(c1.readyState, 3, "old socket of the same device closed");
  console.log("SERVER TESTS PASS");
  process.exit(0);
});
setTimeout(() => {
  console.log("SERVER TEST TIMEOUT");
  process.exit(1);
}, 5000);
