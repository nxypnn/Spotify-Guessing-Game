const http = require('http'), fs = require('fs'), path = require('path');
const { WebSocketServer } = require('ws');

const MAX_PLAYERS = 20, MAX_SONGS_EACH = 20, MAX_SONGS = 400;

const page = fs.readFileSync(path.join(__dirname, 'index.html'));
const server = http.createServer((req, res) => {
  // Open /healthz in a browser to check that saving to the database is on.
  if (req.url === '/healthz') return res.end('ok db=' + (pool ? 'on' : 'off') + ' games=' + rooms.size);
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
  votes: [...r.votes].map(([k, m]) => [k, [...m]]), scores: [...r.scores], alias: [...r.alias],
});
const fromJSON = j => ({
  code: j.code, host: j.host, phase: j.phase, idx: j.idx, revealed: j.revealed, order: j.order, songs: j.songs, touched: j.touched,
  players: new Map(j.players.map(([id, p]) => [id, { name: p.name, away: !!p.away, socks: new Set() }])),
  votes: new Map(j.votes.map(([k, a]) => [k, new Map(a)])), scores: new Map(j.scores), alias: new Map(j.alias || []),
  playing: false, seq: 0,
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
let flushing = false;
async function flush(all) {
  if (!pool || flushing) return;
  flushing = true;
  try {
    for (const c of all ? [...rooms.keys()] : [...dirty]) {
      dirty.delete(c);
      const r = rooms.get(c);
      if (!r) continue;
      try { await pool.query('INSERT INTO rooms (code, data) VALUES ($1, $2) ON CONFLICT (code) DO UPDATE SET data = $2', [c, JSON.stringify(toJSON(r))]); }
      catch (e) { console.error('Save failed:', e.message); dirty.add(c); }
    }
  } finally { flushing = false; }
}
setInterval(() => flush(false), 2000);

// When Render stops this copy (a deploy or restart), save every game first.
let stopping = false;
async function shutdown() {
  if (stopping) return;
  stopping = true;
  const bail = setTimeout(() => process.exit(0), 8000);
  while (flushing) await new Promise(res => setTimeout(res, 50));
  await flush(true);
  clearTimeout(bail);
  process.exit(0);
}
process.on('SIGTERM', shutdown);
process.on('SIGINT', shutdown);

const LETTERS = 'ABCDEFGHJKLMNPQRSTUVWXYZ';
const newCode = () => {
  let c;
  do { c = Array.from({ length: 4 }, () => LETTERS[Math.floor(Math.random() * LETTERS.length)]).join(''); } while (rooms.has(c));
  return c;
};
const trackIds = t => [...new Set([...t.matchAll(/(?:track\/|spotify:track:)([A-Za-z0-9]{22})/g)].map(x => x[1]))];
const shuffle = a => { for (let i = a.length - 1; i > 0; i--) { const j = Math.floor(Math.random() * (i + 1)); [a[i], a[j]] = [a[j], a[i]]; } return a; };
const here = (r, id) => { const p = r.players.get(id); return !!p && !p.away; };
const norm = s => String(s || '').trim().replace(/\s+/g, ' ').toLowerCase();
// Another player in the room with the same name (ignoring case and extra spaces).
const findTwin = (room, name, exceptId) => [...room.players].find(([id, p]) => id !== exceptId && norm(p.name) === norm(name));

// Album cover for the background, from Spotify's public oEmbed lookup.
async function fetchArt(r, song) {
  try {
    const res = await fetch('https://open.spotify.com/oembed?url=' + encodeURIComponent('https://open.spotify.com/track/' + song.id), { signal: AbortSignal.timeout(6000) });
    const j = await res.json();
    let changed = false;
    if (/^https:\/\/[A-Za-z0-9._~\/-]+$/.test(j.thumbnail_url || '')) { song.art = j.thumbnail_url; changed = true; }
    if (typeof j.title === 'string' && j.title.trim()) { song.title = j.title.trim().slice(0, 120); changed = true; }
    if (changed) { save(r); send(r); }
  } catch {}
}

// What each player may see. The submitter of the current song is only
// included after the host reveals it, so nobody can peek in the browser.
function view(r, pid) {
  const cur = r.phase === 'play' ? r.songs.find(s => s.id === r.order[r.idx]) : null;
  const v = {
    room: r.code, phase: r.phase, me: pid, host: r.host === pid,
    players: [...r.players].map(([id, p]) => ({ id, name: p.name, online: p.socks.size > 0, away: p.away,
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
  // Once the game is over, everyone gets the full song list for the playlist.
  if (r.phase === 'done') {
    v.list = r.order.map(id => r.songs.find(s => s.id === id)).filter(Boolean)
      .map(s => ({ id: s.id, title: s.title || '', by: (r.players.get(s.by) || {}).name || '' }));
  }
  return v;
}
function send(r) {
  for (const [pid, p] of r.players) {
    if (!p.socks.size) continue;
    const text = JSON.stringify(view(r, pid));
    for (const w of p.socks) if (w.readyState === 1) w.send(text);
  }
}

wss.on('connection', ws => {
  let r = null, pid = null;
  const err = s => { try { ws.send(JSON.stringify({ err: s })); } catch {} };
  ws.on('error', () => {});

  function handle(raw) {
    let m; try { m = JSON.parse(raw); } catch { return; }
    if (!m || m.t === 'ping') return;

    if (m.t === 'create' || m.t === 'join') {
      if (typeof m.pid !== 'string' || !/^[a-z0-9]{6,16}$/.test(m.pid)) return;
      const name = String(m.name || '').trim().replace(/\s+/g, ' ').slice(0, 20);
      let room;
      if (m.t === 'create') {
        if (!name) return err('Enter your name first.');
        room = { code: newCode(), host: m.pid, phase: 'lobby', players: new Map(), songs: [], order: [], idx: 0, revealed: false,
                 votes: new Map(), scores: new Map(), alias: new Map(), playing: false, seq: 0, touched: Date.now() };
        rooms.set(room.code, room);
      } else {
        room = rooms.get(String(m.room || '').trim().toUpperCase());
        if (!room) return err('No game with that code.');
      }
      // A device we already know keeps its player. A new device that types the
      // name of an existing player becomes that same player (phone + laptop).
      let id = room.alias.get(m.pid) || m.pid;
      let p = room.players.get(id);
      if (!p && m.t === 'join' && name) {
        const twin = findTwin(room, name, null);
        if (twin) { id = twin[0]; p = twin[1]; room.alias.set(m.pid, id); }
      }
      if (!p) {
        if (!name) return err('Enter your name first.');
        if (room.phase !== 'lobby') return err('That game has already started. To get back in, use the exact name you joined with.');
        if (room.players.size >= MAX_PLAYERS) return err('That game is full.');
        p = { name, away: false, socks: new Set() };
        room.players.set(id, p);
      }
      p.socks.add(ws);
      if (p.socks.size > 5) { const old = p.socks.values().next().value; p.socks.delete(old); old.close(); }
      r = room; pid = id;
      r.touched = Date.now();
      // Games finished before song titles were saved: look the titles up once.
      if (room.phase === 'done' && !room.metaAsked) {
        room.metaAsked = true;
        (async () => { for (const s of room.songs.filter(s => !s.title)) await fetchArt(room, s); })();
      }
      save(r);
      return send(r);
    }

    if (!r || !pid || !r.players.has(pid)) return;
    r.touched = Date.now();
    const host = r.host === pid;
    const curId = r.order[r.idx], cur = r.songs.find(s => s.id === curId);

    switch (m.t) {
      case 'add':
        if (r.phase !== 'lobby') break;
        for (const id of trackIds(String(m.text || ''))) {
          if (r.songs.length >= MAX_SONGS || r.songs.filter(s => s.by === pid).length >= MAX_SONGS_EACH) break;
          if (!r.songs.some(s => s.id === id)) { const s = { id, by: pid, art: '' }; r.songs.push(s); fetchArt(r, s); }
        }
        break;
      case 'remove':
        if (r.phase === 'lobby') r.songs = r.songs.filter(s => !(s.id === m.id && s.by === pid));
        break;
      case 'away':
        if (host && r.players.has(m.id)) r.players.get(m.id).away = !!m.away;
        break;
      case 'kick': {
        // Host removes a player. Their songs move to a same-name player if there
        // is one (a duplicate entry), otherwise they leave the pool. Once the
        // game is running, a player whose songs are in play can't be removed.
        const id = String(m.id || ''), p = r.players.get(id);
        if (!host || !p || id === r.host) break;
        const mine = r.songs.filter(s => s.by === id), twin = findTwin(r, p.name, id);
        if (!twin && r.phase !== 'lobby' && mine.length) { err('Their songs are already in the game. Mark them not present instead.'); break; }
        if (twin) {
          mine.forEach(s => { s.by = twin[0]; });
          r.scores.set(twin[0], (r.scores.get(twin[0]) || 0) + (r.scores.get(id) || 0));
        } else r.songs = r.songs.filter(s => s.by !== id);
        r.scores.delete(id);
        for (const [sid, vs] of r.votes) {
          vs.delete(id);
          for (const [voter, guess] of [...vs]) if (guess === id) { if (twin) vs.set(voter, twin[0]); else vs.delete(voter); }
          if (!vs.size) r.votes.delete(sid);
        }
        for (const [k, v] of [...r.alias]) if (k === id || v === id) r.alias.delete(k);
        r.players.delete(id);
        for (const w of p.socks) { try { w.send(JSON.stringify({ kicked: true })); } catch {} }
        break;
      }
      case 'start':
        if (host && r.phase === 'lobby' && r.songs.length && r.players.size > 1 && [...r.players.values()].some(p => !p.away)) {
          r.order = shuffle(r.songs.map(s => s.id)); r.idx = 0; r.revealed = false; r.votes = new Map();
          r.playing = false; r.seq++; r.phase = 'play';
          r.songs.filter(s => !s.art || !s.title).forEach(s => fetchArt(r, s));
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
  }

  // One bad message must never take the whole server (and every game) down.
  ws.on('message', raw => { try { handle(raw); } catch (e) { console.error('Message error:', e); } });

  ws.on('close', () => {
    if (!r || !pid) return;
    const p = r.players.get(pid);
    if (p && p.socks.delete(ws)) send(r);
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
