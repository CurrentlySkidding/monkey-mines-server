# Monkey Mines server

Lobby + relay WebSocket server for the Monkey Mines Quest VR game, with accounts, ranks, moderation and anti-cheat.

- Run locally: `npm install && npm start` (port 8787, or `PORT`)
- Test: `npm test` (starts the server twice: accounts, tokens, persistence, ranks, kick/ban, rate limit, movement/ore/cart checks)
- Deploy: Render free web service (see `render.yaml`); pushes to `main` auto-deploy.

## Environment (Render dashboard -> monkey-mines -> Environment)
- `UPSTASH_REDIS_REST_URL`, `UPSTASH_REDIS_REST_TOKEN`: free Upstash Redis database. Without them accounts live in a
  local file that Render wipes on every restart/sleep.
- `OWNER_CODE`: letters/digits only, 8+ chars. Type `claim <code>` in the lobby computer's Terminal to become owner.
  One-time: to move ownership to another account, set a new code.

## levels.json
Ore spots/values, carts, spawns and the lobby box the server checks against, plus `sig` (hash of the game's
`cave/meta.json` + `mall/meta.json`). Clients with a different `sig` get "GAME OUTDATED". `build_apk.bat`
regenerates it (`--dump-levels`); push the server whenever it changes.

## Protocol (JSON over wss)
Client -> server: `hello {name,color,acct,token,dev,v}`, `code`, `look`, `s`, `start`, `ore`, `cart`, `caught`, `m`,
`claim {code}`, `mod {op: kick|ban|unban|mute|unmute|admin|unadmin, who: "#sessionId"|accountId|name, mins}`,
`players`, `bans`.
Server -> client: `account {acct,token}` (first visit), `you {acct,rank,name,color,muted}`, `welcome`, `joined`,
`left`, `look` (with rank), relayed game messages (with sender `id`), `modres {ok,msg}`, `players`, `bans`,
`denied {why}`, `kicked {why}`.
