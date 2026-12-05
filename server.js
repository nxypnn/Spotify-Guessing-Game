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

// ---- Saving games. With DATABASE_URL set, games survive restarts and sleeping. ----
let pool = null;
const dirty = new Set();
const save = r => dirty.add(r.code);
const toJSON = r => ({
  code: r.code, host: r.host, phase: r.phase, idx: r.idx, revealed: r.revealed, order: r.order, songs: r.songs, touched: r.touched,
  players: [...r.players].map(([id, p]) => [id, { name: p.name, away: p.away }]),
  votes: [...r.votes].map(([k, m]) => [k, [...m]]), scores: [...r.scores],
});
const fromJSON = j => ({
  code: j.code, host: j.host, phase: j.phase, idx: j.idx, revealed: j.revealed, order: j.order, songs: j.songs, touched: j.touched,
  players: new Map(j.players.map(([id, p]) => [id, { name: p.name, away: !!p.away, ws: null }])),
  votes: new Map(j.votes.map(([k, a]) => [k, new Map(a)])), scores: new Map(j.scores), playing: false, seq: 0,
});
async function initDb() {
  const url = process.env.DATABASE_URL;
  if (!url) return console.log('No DATABASE_URL: games are kept in memory only.');
  try {
    const { Pool } = require('pg');
    pool = new Pool({ connectionString: url, connectionTimeoutMillis: 8000, ssl: /\.render\.com/.test(url) ? { rejectUnauthorized: false } : undefined });
    await pool.query('CREATE TABLE IF NOT EXISTS rooms (code text PRIMARY KEY, data jsonb NOT NULL)');
    const { rows } = await pool.query('SELECT data FROM rooms');
    for (const row of rows) { const r = fromJSON(row.data); rooms.set(r.code, r); }
    console.log('Loaded ' + rows.length + ' saved games.');
  } catch (e) { console.error('Database unavailable, using memory only:', e.message); pool = null; }
}
setInterval(async () => {
  if (!pool || !dirty.size) return;
  for (const c of [...dirty]) {
    dirty.delete(c);
    const r = rooms.get(c);
    if (!r) continue;
    try { await pool.query('INSERT INTO rooms (code, data) VALUES ($1, $2) ON CONFLICT (code) DO UPDATE SET data = $2', [c, JSON.stringify(toJSON(r))]); }
    catch (e) { console.error('Save failed:', e.message); dirty.add(c); }
  }
}, 2000);

const LETTERS = 'ABCDEFGHJKLMNPQRSTUVWXYZ';
const newCode = () => {
  let c;
  do { c = Array.from({ length: 4 }, () => LETTERS[Math.floor(Math.random() * LETTERS.length)]).join(''); } while (rooms.has(c));
  return c;
};
const trackIds = t => [...new Set([...t.matchAll(/(?:track\/|spotify:track:)([A-Za-z0-9]{22})/g)].map(x => x[1]))];
const shuffle = a => { for (let i = a.length - 1; i > 0; i--) { const j = Math.floor(Math.random() * (i + 1)); [a[i], a[j]] = [a[j], a[i]]; } return a; };
const here = (r, id) => { const p = r.players.get(id); return !!p && !p.away; };

// Album cover for the background, from Spotify's public oEmbed lookup.
async function fetchArt(r, song) {
  try {
    const res = await fetch('https://open.spotify.com/oembed?url=' + encodeURIComponent('https://open.spotify.com/track/' + song.id), { signal: AbortSignal.timeout(6000) });
    const j = await res.json();
    if (/^https:\/\/[A-Za-z0-9._~\/-]+$/.test(j.thumbnail_url || '')) { song.art = j.thumbnail_url; save(r); send(r); }
  } catch {}
}

// What each player may see. The submitter of the current song is only
// included after the host reveals it, so nobody can peek in the browser.
function view(r, pid) {
  const cur = r.phase === 'play' ? r.songs.find(s => s.id === r.order[r.idx]) : null;
  const v = {
    room: r.code, phase: r.phase, me: pid, host: r.host === pid,
    players: [...r.players].map(([id, p]) => ({ id, name: p.name, online: !!p.ws, away: p.away,
      songs: r.songs.filter(s => s.by === id).length, score: r.scores.get(id) || 0 })),
    mine: r.songs.filter(s => s.by === pid).map(s => s.id),
    total: r.order.length, idx: r.idx, revealed: r.revealed, playing: r.playing, seq: r.seq,
  };
  if (cur) {
    const vs = r.votes.get(cur.id) || new Map();
    const voters = [...vs].filter(([id]) => here(r, id) && id !== cur.by);
    const need = [...r.players].filter(([id, p]) => !p.away && id !== cur.by).length;
    v.cur = { id: cur.id, art: cur.art || '', own: cur.by === pid, pick: vs.get(pid) || null, got: voters.length, need, all: need > 0 && voters.length >= need };
    if (r.revealed) { v.cur.by = cur.by; v.cur.right = voters.filter(([, g]) => g === cur.by).map(([id]) => id); }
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
        room = { code: newCode(), host: m.pid, phase: 'lobby', players: new Map(), songs: [], order: [], idx: 0, revealed: false,
                 votes: new Map(), scores: new Map(), playing: false, seq: 0, touched: Date.now() };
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
        room.players.set(m.pid, { name, away: false, ws });
      } else {
        if (p.ws && p.ws !== ws) p.ws.close();
        p.ws = ws;
      }
      r = room; pid = m.pid;
      save(r);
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
          if (!r.songs.some(s => s.id === id)) { const s = { id, by: pid, art: '' }; r.songs.push(s); fetchArt(r, s); }
        }
        break;
      case 'remove':
        if (r.phase === 'lobby') r.songs = r.songs.filter(s => !(s.id === m.id && s.by === pid));
        break;
      case 'away':
        if (host && r.players.has(m.id)) r.players.get(m.id).away = !!m.away;
        break;
      case 'start':
        if (host && r.phase === 'lobby' && r.songs.length && r.players.size > 1 && [...r.players.values()].some(p => !p.away)) {
          r.order = shuffle(r.songs.map(s => s.id)); r.idx = 0; r.revealed = false; r.votes = new Map();
          r.playing = false; r.seq++; r.phase = 'play';
          r.songs.filter(s => !s.art).forEach(s => fetchArt(r, s));
        }
        break;
      case 'play': case 'pause':
        if (host && r.phase === 'play') { r.playing = m.t === 'play'; r.seq++; }
        break;
      case 'vote':
        if (r.phase === 'play' && !r.revealed && cur && here(r, pid) && cur.by !== pid && m.guess !== pid && r.players.has(m.guess)) {
          if (!r.votes.has(curId)) r.votes.set(curId, new Map());
          r.votes.get(curId).set(pid, m.guess);
        }
        break;
      case 'reveal':
        if (host && r.phase === 'play' && !r.revealed && cur) {
          for (const [voter, guess] of r.votes.get(curId) || []) if (guess === cur.by && voter !== cur.by && here(r, voter)) r.scores.set(voter, (r.scores.get(voter) || 0) + 1);
          r.revealed = true;
        }
        break;
      case 'next':
        if (host && r.phase === 'play' && r.revealed) {
          r.playing = false; r.seq++;
          if (r.idx + 1 >= r.order.length) r.phase = 'done'; else { r.idx++; r.revealed = false; }
        }
        break;
      case 'reset':
        if (host && r.phase === 'done') { r.songs = []; r.order = []; r.votes = new Map(); r.scores = new Map(); r.idx = 0; r.revealed = false; r.playing = false; r.seq++; r.phase = 'lobby'; }
        break;
    }
    save(r);
    send(r);
  });

  ws.on('close', () => {
    if (!r || !pid) return;
    const p = r.players.get(pid);
    if (p && p.ws === ws) { p.ws = null; send(r); }
  });
});

// Drop games nobody has touched for 14 days.
setInterval(() => {
  for (const [c, r] of rooms) if (Date.now() - r.touched > 14 * 864e5) {
    rooms.delete(c);
    if (pool) pool.query('DELETE FROM rooms WHERE code = $1', [c]).catch(() => {});
  }
}, 600e3);

initDb().then(() => server.listen(process.env.PORT || 3000, () => console.log('Listening on ' + (process.env.PORT || 3000))));
