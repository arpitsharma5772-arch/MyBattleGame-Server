import http from 'node:http';
import { WebSocketServer } from 'ws';
import { randomUUID } from 'node:crypto';

const PORT = Number(process.env.PORT || 3000);
const MAX_PLAYERS = 100;
const TICK_MS = 50; // 20 server updates per second
const MAX_MESSAGE_BYTES = 16 * 1024;
const rooms = new Map();
const server = http.createServer((req, res) => {
  if (req.url === '/health') {
    res.writeHead(200, { 'content-type': 'application/json' });
    return res.end(JSON.stringify({ ok: true, service: 'MyBattleGame multiplayer server', rooms: rooms.size }));
  }
  res.writeHead(200, { 'content-type': 'text/plain; charset=utf-8' });
  res.end('MyBattleGame multiplayer server is running.');
});
const wss = new WebSocketServer({ server, maxPayload: MAX_MESSAGE_BYTES });

function cleanText(v, max = 24) { return String(v ?? '').replace(/[<>\u0000-\u001f]/g, '').trim().slice(0, max) || 'खिलाड़ी'; }
function finite(v, fallback = 0, min = -10000, max = 10000) { const n = Number(v); return Number.isFinite(n) ? Math.max(min, Math.min(max, n)) : fallback; }
function send(ws, type, data) { if (ws.readyState === ws.OPEN) ws.send(JSON.stringify({ type, data })); }
function broadcast(room, type, data, except = null) {
  const packet = JSON.stringify({ type, data });
  for (const p of room.players.values()) if (p.ws !== except && p.ws.readyState === p.ws.OPEN) p.ws.send(packet);
}
function snapshot(room) { return [...room.players.values()].map(({ ws, ...p }) => p); }
function getRoom(id) {
  if (!rooms.has(id)) rooms.set(id, { id, players: new Map(), matchId: null, startedAt: null });
  return rooms.get(id);
}
function leave(ws) {
  const id = ws.roomId, uid = ws.playerId;
  if (!id || !uid) return;
  const room = rooms.get(id);
  if (!room) return;
  room.players.delete(uid);
  broadcast(room, 'player-left', { id: uid });
  if (!room.players.size) rooms.delete(id);
  ws.roomId = null; ws.playerId = null;
}

wss.on('connection', ws => {
  ws.isAlive = true;
  ws.on('pong', () => { ws.isAlive = true; });
  ws.on('message', raw => {
    let msg;
    try { msg = JSON.parse(raw.toString()); } catch { return send(ws, 'error', { message: 'गलत संदेश' }); }
    const type = msg?.type, d = msg?.data || {};
    if (type === 'join') {
      leave(ws);
      const roomId = cleanText(d.room || 'global-battle-room', 48);
      const room = getRoom(roomId);
      if (room.players.size >= MAX_PLAYERS) return send(ws, 'error', { message: 'यह मैच अभी भरा हुआ है।' });
      const id = randomUUID();
      const player = { id, uid: cleanText(d.uid, 12), name: cleanText(d.name), x: 0, y: 0, z: 0, yaw: 0, hp: 200, alive: true, phase: 'LOBBY', lastUpdate: Date.now(), ws };
      room.players.set(id, player); ws.roomId = roomId; ws.playerId = id;
      send(ws, 'joined', { id, room: roomId, players: snapshot(room), maxPlayers: MAX_PLAYERS, tickRate: 20 });
      broadcast(room, 'player-joined', (({ ws, ...p }) => p)(player), ws);
      return;
    }
    const room = rooms.get(ws.roomId), player = room?.players.get(ws.playerId);
    if (!room || !player) return send(ws, 'error', { message: 'पहले ऑनलाइन कमरे से जुड़ें।' });
    if (type === 'state') {
      player.x = finite(d.x, player.x); player.y = finite(d.y, player.y, -1000, 1000); player.z = finite(d.z, player.z); player.yaw = finite(d.yaw, player.yaw, -1000, 1000);
      player.phase = cleanText(d.phase || player.phase, 20); player.alive = d.alive !== false && player.phase !== 'ELIMINATED'; player.lastUpdate = Date.now();
      broadcast(room, 'state', { id: player.id, name: player.name, x: player.x, y: player.y, z: player.z, yaw: player.yaw, phase: player.phase, alive: player.alive, hp: player.hp }, ws);
    } else if (type === 'match-start') {
      if (room.matchId) return send(ws, 'error', { message: 'इस कमरे में मैच पहले से चल रहा है।' });
      room.matchId = randomUUID(); room.startedAt = Date.now() + 10000;
      broadcast(room, 'match-start', { matchId: room.matchId, startAt: room.startedAt, leader: player.id });
    } else if (type === 'fire') {
      if (!room.matchId || !player.alive) return;
      const shot = { shooter: player.id, x: finite(d.x), y: finite(d.y), z: finite(d.z), dx: finite(d.dx, 0, -1, 1), dy: finite(d.dy, 0, -1, 1), dz: finite(d.dz, 0, -1, 1), weapon: cleanText(d.weapon, 20), at: Date.now() };
      broadcast(room, 'fire', shot, ws);
    } else if (type === 'damage') {
      // Damage is only accepted from a connected player and bounded; full hit validation
      // must be performed by the authoritative simulation before public release.
      const target = room.players.get(String(d.target || ''));
      if (!target || !target.alive || !player.alive || target.id === player.id) return;
      const amount = finite(d.amount, 0, 0, 100);
      if (!amount) return;
      target.hp = Math.max(0, target.hp - amount);
      if (target.hp === 0) target.alive = false;
      broadcast(room, 'damage', { target: target.id, hp: target.hp, alive: target.alive, by: player.id, amount });
    } else if (type === 'chat') {
      broadcast(room, 'chat', { id: player.id, name: player.name, message: cleanText(d.message, 100) }, ws);
    } else if (type === 'leave') leave(ws);
  });
  ws.on('close', () => leave(ws));
  ws.on('error', () => leave(ws));
});

const heartbeat = setInterval(() => {
  for (const ws of wss.clients) {
    if (!ws.isAlive) { ws.terminate(); continue; }
    ws.isAlive = false; ws.ping();
  }
}, 30000);
wss.on('close', () => clearInterval(heartbeat));
server.listen(PORT, '0.0.0.0', () => console.log(`MyBattleGame server listening on ${PORT}`));
