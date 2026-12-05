const http = require('http'), fs = require('fs'), path = require('path');
const { WebSocketServer } = require('ws');

const page = fs.readFileSync(path.join(__dirname, 'index.html'));
const server = http.createServer((req, res) => {
  if (req.url === '/healthz') return res.end('ok');
  res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8' });
  res.end(page);
});
const wss = new WebSocketServer({ server, maxPayload: 10000 });
const rooms = new Map();

const LETTERS = 'ABCDEFGHJKLMNPQRSTUVWXYZ';
const newCode = () => {
  let c;
  do { c = Array.from({ length: 4 }, () => LETTERS[Math.floor(Math.random() * LETTERS.length)]).join(''); } while (rooms.has(c));
  return c;
};
const trackIds = t => [...new Set([...t.matchAll(/(?:track\/|spotify:track:)([A-Za-z0-9]{22})/g)].map(x => x[1]))];
const shuffle = a => { for (let i = a.length - 1; i > 0; i--) { const j = Math.floor(Math.random() * (i + 1)); [a[i], a[j]] = [a[j], a[i]]; } return a; };

// What each player is allowed to see. The submitter of the current song is only
// included after the host reveals it, so nobody can peek at it in the browser.
function view(r, pid) {
  const cur = r.phase === 'play' ? r.songs.find(s => s.id === r.order[r.idx]) : null;
  const v = {
    room: r.code, phase: r.phase, me: pid, host: r.host === pid,
    players: [...r.players].map(([id, p]) => ({
      id, name: p.name, online: !!p.ws,
      songs: r.songs.filter(s => s.by === id).length, score: r.scores.get(id) || 0,
    })),
    mine: r.songs.filter(s => s.by === pid).map(s => s.id),
    total: r.order.length, idx: r.idx, revealed: r.revealed,
  };
  if (cur) {
    const vs = r.votes.get(cur.id) || new Map();
    v.cur = { id: cur.id, own: cur.by === pid, pick: vs.get(pid) || null, got: vs.size, need: r.players.size - 1 };
    if (r.revealed) { v.cur.by = cur.by; v.cur.right = [...vs].filter(([, g]) => g === cur.by).map(([id]) => id); }
  }
  return v;
}
function send(r) {
  for (const [pid, p] of r.players) if (p.ws && p.ws.readyState === 1) p.ws.send(JSON.stringify(view(r, pid)));
}

wss.on('connection', ws => {
  let r = null, pid = null;
  const err = s => ws.send(JSON.stringify({ err: s }));

  ws.on('message', raw => {
    let m; try { m = JSON.parse(raw); } catch { return; }
    if (!m || m.t === 'ping') return;

    if (m.t === 'create' || m.t === 'join') {
      if (typeof m.pid !== 'string' || !/^[a-z0-9]{6,16}$/.test(m.pid)) return;
      const name = String(m.name || '').trim().slice(0, 20);
      let room;
      if (m.t === 'create') {
        if (!name) return err('Enter your name first.');
        room = { code: newCode(), host: m.pid, phase: 'lobby', players: new Map(), songs: [], order: [], idx: 0,
                 revealed: false, votes: new Map(), scores: new Map(), touched: Date.now() };
        rooms.set(room.code, room);
      } else {
        room = rooms.get(String(m.room || '').trim().toUpperCase());
        if (!room) return err('No game with that code.');
      }
      const p = room.players.get(m.pid);
      if (!p) {
        if (!name) return err('Enter your name first.');
        if (room.phase !== 'lobby') return err('That game has already started.');
        if (room.players.size >= 12) return err('That game is full.');
        room.players.set(m.pid, { name, ws });
      } else {
        if (p.ws && p.ws !== ws) p.ws.close();
        p.ws = ws;
      }
      r = room; pid = m.pid;
      return send(r);
    }

    if (!r || !pid) return;
    r.touched = Date.now();
    const host = r.host === pid;
    const curId = r.order[r.idx], cur = r.songs.find(s => s.id === curId);

    switch (m.t) {
      case 'add':
        if (r.phase !== 'lobby') break;
        for (const id of trackIds(String(m.text || ''))) {
          if (r.songs.length >= 200 || r.songs.filter(s => s.by === pid).length >= 20) break;
          if (!r.songs.some(s => s.id === id)) r.songs.push({ id, by: pid });
        }
        break;
      case 'remove':
        if (r.phase === 'lobby') r.songs = r.songs.filter(s => !(s.id === m.id && s.by === pid));
        break;
      case 'start':
        if (host && r.phase === 'lobby' && r.songs.length && r.players.size > 1) {
          r.order = shuffle(r.songs.map(s => s.id)); r.idx = 0; r.revealed = false; r.votes = new Map(); r.phase = 'play';
        }
        break;
      case 'vote':
        if (r.phase === 'play' && !r.revealed && cur && cur.by !== pid && m.guess !== pid && r.players.has(m.guess)) {
          if (!r.votes.has(curId)) r.votes.set(curId, new Map());
          r.votes.get(curId).set(pid, m.guess);
        }
        break;
      case 'reveal':
        if (host && r.phase === 'play' && !r.revealed && cur) {
          for (const [voter, guess] of r.votes.get(curId) || []) if (guess === cur.by) r.scores.set(voter, (r.scores.get(voter) || 0) + 1);
          r.revealed = true;
        }
        break;
      case 'next':
        if (host && r.phase === 'play' && r.revealed) {
          if (r.idx + 1 >= r.order.length) r.phase = 'done'; else { r.idx++; r.revealed = false; }
        }
        break;
      case 'reset':
        if (host && r.phase === 'done') { r.songs = []; r.order = []; r.votes = new Map(); r.scores = new Map(); r.idx = 0; r.revealed = false; r.phase = 'lobby'; }
        break;
    }
    send(r);
  });

  ws.on('close', () => {
    if (!r || !pid) return;
    const p = r.players.get(pid);
    if (p && p.ws === ws) { p.ws = null; send(r); }
  });
});

// Games live in memory; drop ones nobody has touched for 6 hours.
setInterval(() => { for (const [c, r] of rooms) if (Date.now() - r.touched > 6 * 3600e3) rooms.delete(c); }, 600e3);
server.listen(process.env.PORT || 3000, () => console.log('Listening on ' + (process.env.PORT || 3000)));
