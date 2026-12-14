const http = require('http'), fs = require('fs'), path = require('path');
const { WebSocketServer, WebSocket } = require('ws');

let cfg;
try { cfg = JSON.parse(fs.readFileSync(path.join(__dirname, 'config.json'), 'utf8').replace(/^\uFEFF/, '')); }
catch { console.error('Erro no config.json: confira as aspas e vírgulas.'); process.exit(1); }
const senha = String(cfg.senha || ''), adminPass = String(cfg.admin || '');

const PORT = process.env.PORT || 3000;
const server = http.createServer((req, res) => {
  res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8' });
  fs.createReadStream(path.join(__dirname, 'public', 'index.html')).pipe(res);
});
const wss = new WebSocketServer({ server, maxPayload: 3_000_000 });
const users = new Map(), banned = new Set();
const dataFile = path.join(__dirname, 'dados.json');
let db = { rooms: ['geral', 'jogos', 'estudos', 'resenha'], history: {} };
try { db = JSON.parse(fs.readFileSync(dataFile, 'utf8')); } catch {}
let nextId = 1, nextMsg = 1 + Math.max(0, ...Object.values(db.history).flat().map(x => x.id));
const save = () => fs.writeFileSync(dataFile, JSON.stringify(db, (k, v) => k === 'from' ? undefined : v));
const historyOf = room => db.history['#' + room] ||= [];

const send = (ws, msg) => ws.readyState === WebSocket.OPEN && ws.send(JSON.stringify(msg));
const toRoom = (room, msg, except) => {
  for (const [id, u] of users) if (u.room === room && id !== except) send(u.ws, msg);
};

wss.on('connection', ws => {
  const id = nextId++;
  let blocked = false;
  ws.on('message', raw => {
    let m;
    try { m = JSON.parse(raw); } catch { return; }
    if (!m || blocked) return;
    const me = users.get(id);
    const fail = text => {
      blocked = true;
      setTimeout(() => { send(ws, { type: 'error', text }); ws.close(); }, 1000);
    };

    if (m.type === 'join') {
      const name = me ? me.name : String(m.name || '').trim().slice(0, 20);
      const room = db.rooms.includes(m.room) ? m.room : 'geral';
      let admin = me?.admin;
      if (!me) {
        const pass = String(m.pass || '');
        admin = !!adminPass && pass === adminPass;
        if (senha && pass !== senha && !admin) return fail('Senha errada.');
        if (!name) return;
        if (banned.has(name.toLowerCase())) return fail('Esse nome foi expulso.');
        if ([...users.values()].some(u => u.name.toLowerCase() === name.toLowerCase()))
          return fail('Esse nome já está em uso.');
      } else toRoom(me.room, { type: 'left', id }, id);
      const others = [...users].filter(([i, u]) => u.room === room && i !== id);
      users.set(id, { ws, name, room, admin, status: me?.status, avatar: me?.avatar });
      send(ws, { type: 'welcome', id, room, admin, rooms: db.rooms, history: historyOf(room), peers: others.map(([i, u]) => ({ id: i, name: u.name, status: u.status, avatar: u.avatar })) });
      others.filter(([, u]) => u.rec).forEach(([, u]) => send(ws, { type: 'rec', name: u.name, on: true }));
      toRoom(room, { type: 'joined', id, name }, id);
    } else if (!me) {
      return;
    } else if (m.type === 'signal') {
      const to = users.get(m.to);
      if (to && to.room === me.room) send(to.ws, { type: 'signal', from: id, data: m.data });
    } else if (m.type === 'chat') {
      const list = historyOf(me.room);
      const msg = { type: 'chat', id: nextMsg++, from: id, name: me.name, avatar: me.avatar, ts: Date.now(), text: String(m.text || '').slice(0, 1000), votes: [] };
      const old = list.find(x => x.id === m.reply);
      if (old) msg.reply = { name: old.name, text: (old.text || 'enquete').slice(0, 80) };
      if (typeof m.file?.data === 'string' && m.file.data.startsWith('data:'))
        msg.file = { name: String(m.file.name).slice(0, 80), data: m.file.data };
      if (Array.isArray(m.poll?.options))
        msg.poll = { q: String(m.poll.q).slice(0, 200), options: m.poll.options.slice(0, 5).map(o => String(o).slice(0, 60)) };
      list.push(msg.file ? { ...msg, file: undefined, text: '[arquivo: ' + msg.file.name + ']' } : msg);
      if (list.length > 100) list.shift();
      save();
      toRoom(me.room, msg);
    } else if (['react', 'edit', 'del'].includes(m.type)) {
      const list = historyOf(me.room), x = list.find(y => y.id === m.msg);
      if (!x) return;
      if (m.type === 'react') {
        const v = m.value, max = x.poll ? x.poll.options.length : 4;
        if (!Number.isInteger(v) || v < 0 || v >= max) return;
        const had = x.votes[v]?.includes(me.name);
        x.votes = Array.from({ length: max }, (_, i) => (x.votes[i] || []).filter(n => n !== me.name || (!x.poll && i !== v)));
        if (!had) x.votes[v].push(me.name);
        toRoom(me.room, { type: 'react', msg: x.id, votes: x.votes });
      } else if (m.type === 'edit' && x.from === id && m.text) {
        x.text = String(m.text).slice(0, 1000); x.edited = true;
        toRoom(me.room, { type: 'edit', msg: x.id, text: x.text });
      } else if (m.type === 'del' && (x.from === id || me.admin)) {
        list.splice(list.indexOf(x), 1);
        toRoom(me.room, { type: 'del', msg: x.id });
      }
      save();
    } else if (m.type === 'typing') {
      toRoom(me.room, { type: 'typing', name: me.name }, id);
    } else if (m.type === 'status') {
      me.status = String(m.status).slice(0, 30);
      me.avatar = [...String(m.avatar)].slice(0, 2).join('');
      toRoom(me.room, { type: 'status', id, status: me.status, avatar: me.avatar }, id);
    } else if (m.type === 'pm') {
      const to = [...users.values()].find(u => u.name.toLowerCase() === String(m.to).trim().toLowerCase());
      if (!to) return send(ws, { type: 'info', text: 'Essa pessoa não está online.' });
      const pm = { type: 'pm', from: me.name, to: to.name, text: String(m.text).slice(0, 1000) };
      send(to.ws, pm);
      if (to.ws !== ws) send(ws, pm);
    } else if (m.type === 'newroom') {
      const r = String(m.name).trim().toLowerCase();
      if (!/^[\p{L}\p{N}][\p{L}\p{N} _-]{0,19}$/u.test(r) || db.rooms.includes(r) || db.rooms.length >= 20) return;
      db.rooms.push(r); save();
      users.forEach(u => send(u.ws, { type: 'rooms', rooms: db.rooms }));
    } else if (m.type === 'fx' && Date.now() - (me.lastFx || 0) > 1500) {
      me.lastFx = Date.now();
      toRoom(me.room, { type: 'fx', fx: String(m.fx), name: me.name });
    } else if (m.type === 'rec') {
      me.rec = !!m.on;
      toRoom(me.room, { type: 'rec', on: me.rec, name: me.name });
    } else if (m.type === 'kick' && me.admin) {
      const to = users.get(m.to);
      if (!to || to.admin) return;
      banned.add(to.name.toLowerCase());
      send(to.ws, { type: 'kicked' });
      to.ws.close();
    }
  });

  ws.on('close', () => {
    const me = users.get(id);
    if (!me) return;
    users.delete(id);
    toRoom(me.room, { type: 'left', id });
  });
});

server.listen(PORT, () => console.log(`Amigões LOKOS no ar: http://localhost:${PORT} (${senha ? 'com' : 'SEM'} senha)`));
