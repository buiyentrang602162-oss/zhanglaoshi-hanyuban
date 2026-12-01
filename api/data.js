// Máy chủ lưu dữ liệu chung cho trang 张老师 · 汉语班
// Chạy trên Vercel (thư mục api/), lưu vào Upstash Redis nối qua tab Storage của Vercel.
const crypto = require('crypto');

function store() {
  const e = process.env;
  let url = e.KV_REST_API_URL || e.UPSTASH_REDIS_REST_URL;
  let tok = e.KV_REST_API_TOKEN || e.UPSTASH_REDIS_REST_TOKEN;
  if (!url || !tok) {
    for (const k of Object.keys(e)) {
      if (/(KV_REST_API_URL|REDIS_REST_URL)$/.test(k) && e[k]) {
        const t = e[k.replace(/URL$/, 'TOKEN')];
        if (t) { url = e[k]; tok = t; break; }
      }
    }
  }
  return url && tok ? { url: url.replace(/\/$/, ''), tok } : null;
}

async function cmd(db, args) {
  const r = await fetch(db.url, {
    method: 'POST',
    headers: { Authorization: 'Bearer ' + db.tok, 'Content-Type': 'application/json' },
    body: JSON.stringify(args.map(String)),
  });
  const j = await r.json().catch(() => ({}));
  if (!r.ok || j.error) throw new Error('redis: ' + (j.error || r.status));
  return j.result;
}

const K = {
  users: 'zl:users', code: 'zl:code', data: 'zl:data', rev: 'zl:rev', lock: 'zl:lock', sess: 'zl:s:',
  mcode: 'zl:mcode', mgr: 'zl:m:', mfail: 'zl:mf:', log: 'zl:log', bak: 'zl:bak:', baks: 'zl:baks',
};
const SESSION_SEC = 60 * 60 * 24 * 60; // 60 ngày
const MGR_SEC = 60 * 60 * 12;          // mở khu Quản lý 12 giờ
const BAK_DAYS = 14;                   // giữ 14 bản sao lưu theo ngày
const LOG_MAX = 3000;                  // giữ 3000 dòng nhật ký gần nhất

function hashPw(pw, salt) {
  return crypto.pbkdf2Sync(String(pw), String(salt), 100000, 32, 'sha256').toString('hex');
}
function safeEq(a, b) {
  const x = Buffer.from(String(a)), y = Buffer.from(String(b));
  return x.length === y.length && crypto.timingSafeEqual(x, y);
}
function newCode() { return crypto.randomBytes(4).toString('hex').toUpperCase().slice(0, 6); }
function pub(u) { return { email: u.email, name: u.name, role: u.role }; }
function today() { return new Date(Date.now() + 7 * 3600e3).toISOString().slice(0, 10); } // giờ Việt Nam

async function session(db, token) {
  if (!token || !/^[a-f0-9]{48}$/.test(token)) return null;
  const em = await cmd(db, ['GET', K.sess + token]);
  if (!em) return null;
  const raw = await cmd(db, ['HGET', K.users, em]);
  const u = raw ? JSON.parse(raw) : null;
  return u && !u.locked ? u : null;
}
async function startSession(db, u) {
  const token = crypto.randomBytes(24).toString('hex');
  await cmd(db, ['SET', K.sess + token, u.email, 'EX', SESSION_SEC]);
  return token;
}
async function readBody(req) {
  if (req.body && typeof req.body === 'object') return req.body;
  if (typeof req.body === 'string') return JSON.parse(req.body || '{}');
  const chunks = [];
  for await (const c of req) chunks.push(c);
  return JSON.parse(Buffer.concat(chunks).toString('utf8') || '{}');
}
async function withLock(db, fn) {
  let got = null;
  for (let i = 0; i < 20 && !got; i++) {
    got = await cmd(db, ['SET', K.lock, '1', 'NX', 'PX', '5000']);
    if (!got) await new Promise((r) => setTimeout(r, 150));
  }
  if (!got) return { busy: true };
  try { return await fn(); } finally { await cmd(db, ['DEL', K.lock]); }
}
async function addLog(db, u, entries) {
  if (!entries.length) return;
  const t = Date.now();
  const rows = entries.map((e) => JSON.stringify(Object.assign({ t, u: u.name, e: u.email }, e)));
  await cmd(db, ['LPUSH', K.log, ...rows.reverse()]);
  await cmd(db, ['LTRIM', K.log, 0, LOG_MAX - 1]);
}
// Sao lưu dữ liệu cũ một lần mỗi ngày (bản đầu tiên trong ngày), giữ BAK_DAYS ngày
async function dailyBackup(db, oldRaw) {
  if (!oldRaw) return;
  const d = today();
  const ok = await cmd(db, ['SET', K.bak + d, oldRaw, 'NX', 'EX', (BAK_DAYS + 1) * 86400]);
  if (!ok) return;
  let list = [];
  try { list = JSON.parse((await cmd(db, ['GET', K.baks])) || '[]'); } catch (e) { list = []; }
  list = list.filter((x) => x !== d);
  list.unshift(d);
  const drop = list.slice(BAK_DAYS);
  list = list.slice(0, BAK_DAYS);
  await cmd(db, ['SET', K.baks, JSON.stringify(list)]);
  for (const x of drop) await cmd(db, ['DEL', K.bak + x]);
}

// So sánh dữ liệu cũ và mới để ghi nhật ký (ai sửa gì)
function diff(o, n) {
  o = o || {}; n = n || {};
  const out = [];
  const by = (a) => { const m = {}; (a || []).forEach((x) => { if (x && x.id) m[x.id] = x; }); return m; };
  const oc = by(o.classes), nc = by(n.classes), os = by(o.students), ns = by(n.students), ot = by(o.teachers), nt = by(n.teachers);
  const cname = (id) => (nc[id] || oc[id] || {}).name || '';
  const tname = (id) => (nt[id] || ot[id] || {}).name || '';
  const J = (x) => JSON.stringify(x === undefined ? null : x);
  // Lớp
  Object.keys(nc).forEach((id) => { if (!oc[id]) out.push({ a: 'c+', x: nc[id].name }); });
  Object.keys(oc).forEach((id) => { if (!nc[id]) out.push({ a: 'c-', x: oc[id].name }); });
  Object.keys(nc).forEach((id) => {
    const a = oc[id], b = nc[id];
    if (!a) return;
    if (!a.ended && b.ended) { out.push({ a: 'cend', x: b.name }); return; }
    ['name', 'level', 'total', 'start'].forEach((f) => { if (J(a[f]) !== J(b[f])) out.push({ a: 'c~', x: b.name, f, o: a[f] == null ? '' : a[f], v: b[f] == null ? '' : b[f] }); });
    ['teacherId', 'coId', 'taId'].forEach((f) => { if ((a[f] || '') !== (b[f] || '')) out.push({ a: 'c~', x: b.name, f, o: tname(a[f]), v: tname(b[f]) }); });
    if (J(a.slots) !== J(b.slots)) out.push({ a: 'c~', x: b.name, f: 'slots' });
    const od = (a.off || []).map((z) => z.d), nd = (b.off || []).map((z) => z.d);
    const offAdd = nd.filter((d) => od.indexOf(d) < 0), offDel = od.filter((d) => nd.indexOf(d) < 0);
    if (offAdd.length) out.push({ a: 'off+', x: b.name, d: offAdd });
    if (offDel.length) out.push({ a: 'off-', x: b.name, d: offDel });
    const om = by(a.mk), nm = by(b.mk);
    Object.keys(nm).forEach((k) => {
      if (!om[k]) out.push({ a: 'mk+', x: b.name, d: nm[k].d });
      else if (om[k].d !== nm[k].d || om[k].from !== nm[k].from || om[k].to !== nm[k].to || om[k].sh !== nm[k].sh) out.push({ a: 'mk~', x: b.name, o: om[k].d, d: nm[k].d });
    });
    Object.keys(om).forEach((k) => { if (!nm[k]) out.push({ a: 'mk-', x: b.name, d: om[k].d }); });
  });
  // Học viên
  const att = {}, hw = {};
  Object.keys(ns).forEach((id) => { if (!os[id]) out.push({ a: 's+', x: ns[id].name, c: cname(ns[id].cls) }); });
  Object.keys(os).forEach((id) => { if (!ns[id]) out.push({ a: 's-', x: os[id].name }); });
  Object.keys(ns).forEach((id) => {
    const a = os[id], b = ns[id];
    if (!a) return;
    ['name', 'gender', 'dob', 'phone', 'email', 'job', 'goal', 'paid', 'reg', 'status', 'holdFrom'].forEach((f) => {
      if (J(a[f] === undefined ? '' : a[f]) !== J(b[f] === undefined ? '' : b[f])) out.push({ a: 's~', x: b.name, f, o: a[f] == null ? '' : a[f], v: b[f] == null ? '' : b[f] });
    });
    if ((a.cls || '') !== (b.cls || '')) { out.push({ a: 's~', x: b.name, f: 'cls', o: cname(a.cls), v: cname(b.cls) }); return; }
    if ((a.photo || '') !== (b.photo || '')) out.push({ a: 's~', x: b.name, f: 'photo' });
    if (b.cls && J(a.a || {}) !== J(b.a || {})) att[b.cls] = (att[b.cls] || 0) + 1;
    if (b.cls && J(a.h || {}) !== J(b.h || {})) hw[b.cls] = (hw[b.cls] || 0) + 1;
  });
  Object.keys(att).forEach((c) => out.push({ a: 'att', x: cname(c), n: att[c] }));
  Object.keys(hw).forEach((c) => out.push({ a: 'hw', x: cname(c), n: hw[c] }));
  // Giáo viên / trợ giảng
  Object.keys(nt).forEach((id) => { if (!ot[id]) out.push({ a: 't+', x: nt[id].name }); });
  Object.keys(ot).forEach((id) => { if (!nt[id]) out.push({ a: 't-', x: ot[id].name }); });
  Object.keys(nt).forEach((id) => {
    const a = ot[id], b = nt[id];
    if (!a) return;
    ['name', 'phone', 'email', 'role', 'edu', 'exp'].forEach((f) => { if ((a[f] || '') !== (b[f] || '')) out.push({ a: 't~', x: b.name, f, o: a[f] || '', v: b[f] || '' }); });
    if ((a.photo || '') !== (b.photo || '')) out.push({ a: 't~', x: b.name, f: 'photo' });
  });
  // Đợt nghỉ lễ
  const oh = by(o.hols), nh = by(n.hols);
  Object.keys(nh).forEach((id) => { if (!oh[id]) out.push({ a: 'hol+', x: nh[id].why || '', d: [nh[id].from, nh[id].to] }); });
  Object.keys(oh).forEach((id) => { if (!nh[id]) out.push({ a: 'hol-', x: oh[id].why || '', d: [oh[id].from, oh[id].to] }); });
  if (out.length > 60) { const n2 = out.length - 59; out.length = 59; out.push({ a: 'more', n: n2 }); }
  return out;
}

module.exports = async (req, res) => {
  res.setHeader('Cache-Control', 'no-store');
  const send = (code, obj) => { res.statusCode = code; res.setHeader('Content-Type', 'application/json; charset=utf-8'); res.end(JSON.stringify(obj)); };
  if (req.method !== 'POST') return send(405, { error: 'method' });
  const db = store();
  if (!db) return send(500, { error: 'nostore' });
  let b;
  try { b = await readBody(req); } catch (e) { return send(400, { error: 'body' }); }
  try {
    const act = b.act;

    if (act === 'status') {
      const n = await cmd(db, ['HLEN', K.users]);
      return send(200, { hasUsers: Number(n) > 0 });
    }

    if (act === 'register') {
      const name = String(b.name || '').trim().slice(0, 80);
      const email = String(b.email || '').trim().toLowerCase().slice(0, 120);
      const pw = String(b.pw || '');
      const role = b.role === 'tg' ? 'tg' : 'gv';
      if (!name || !/^\S+@\S+\.\S+$/.test(email)) return send(400, { error: 'Vui lòng nhập họ tên và email hợp lệ.' });
      if (pw.length < 6) return send(400, { error: 'Mật khẩu cần có ít nhất 6 ký tự.' });
      const n = Number(await cmd(db, ['HLEN', K.users]));
      if (n > 0) {
        const code = await cmd(db, ['GET', K.code]);
        if (!code || String(b.code || '').trim() !== code) return send(403, { error: 'Mã mời chưa đúng (lưu ý mã phân biệt chữ hoa, chữ thường). Hãy hỏi người đã có tài khoản để lấy mã mời.' });
      }
      const salt = crypto.randomBytes(8).toString('hex');
      const u = { email, name, role, salt, hash: hashPw(pw, salt), at: Date.now() };
      const ok = await cmd(db, ['HSETNX', K.users, email, JSON.stringify(u)]);
      if (!Number(ok)) return send(409, { error: 'Email này đã được đăng ký.' });
      if (n === 0) await cmd(db, ['SET', K.code, newCode()]);
      await addLog(db, u, [{ a: 'reg', x: name }]).catch(() => {});
      return send(200, { token: await startSession(db, u), me: pub(u) });
    }

    if (act === 'login') {
      const email = String(b.email || '').trim().toLowerCase();
      const raw = email ? await cmd(db, ['HGET', K.users, email]) : null;
      const u = raw ? JSON.parse(raw) : null;
      if (!u || !safeEq(hashPw(b.pw || '', u.salt), u.hash)) return send(401, { error: 'Email hoặc mật khẩu chưa đúng.' });
      if (u.locked) return send(403, { error: 'Tài khoản này đã bị khóa. Hãy liên hệ người có mã quản lý.' });
      return send(200, { token: await startSession(db, u), me: pub(u) });
    }

    // Từ đây trở xuống cần đăng nhập
    const u = await session(db, b.token);
    if (!u) return send(401, { error: 'auth' });

    if (act === 'logout') { await cmd(db, ['DEL', K.sess + b.token]); await cmd(db, ['DEL', K.mgr + b.token]); return send(200, { ok: true }); }

    if (act === 'get') {
      const [data, rev] = await Promise.all([cmd(db, ['GET', K.data]), cmd(db, ['GET', K.rev])]);
      const out = { me: pub(u), data: data ? JSON.parse(data) : null, rev: Number(rev || 0) };
      out.code = await cmd(db, ['GET', K.code]);
      return send(200, out);
    }

    if (act === 'rev') {
      return send(200, { rev: Number((await cmd(db, ['GET', K.rev])) || 0) });
    }

    if (act === 'save') {
      if (!b.data || typeof b.data !== 'object' || !Array.isArray(b.data.students)) return send(400, { error: 'data' });
      const body = JSON.stringify(b.data);
      const r = await withLock(db, async () => {
        const cur = Number((await cmd(db, ['GET', K.rev])) || 0);
        const oldRaw = await cmd(db, ['GET', K.data]);
        if (Number(b.rev) !== cur) return { conflict: true, rev: cur, data: oldRaw ? JSON.parse(oldRaw) : null };
        await cmd(db, ['SET', K.data, body]);
        const rev = await cmd(db, ['INCR', K.rev]);
        try { await dailyBackup(db, oldRaw); } catch (e) { /* sao lưu lỗi không làm hỏng việc lưu */ }
        try { await addLog(db, u, diff(oldRaw ? JSON.parse(oldRaw) : null, b.data)); } catch (e) { /* bỏ qua */ }
        return { rev: Number(rev) };
      });
      if (r.busy) return send(503, { error: 'busy' });
      if (r.conflict) return send(409, { error: 'conflict', rev: r.rev, data: r.data });
      return send(200, { rev: r.rev });
    }

    if (act === 'newcode') {
      let code = newCode();
      if (b.code != null && String(b.code).trim() !== '') {
        code = String(b.code).trim();
        if (!/^[A-Za-z0-9-]{4,20}$/.test(code)) return send(400, { error: 'Mã mời chỉ gồm chữ cái không dấu, số hoặc dấu gạch ngang, dài 4 đến 20 ký tự.' });
      }
      await cmd(db, ['SET', K.code, code]);
      return send(200, { code });
    }

    if (act === 'mypw') {
      if (!safeEq(hashPw(b.old || '', u.salt), u.hash)) return send(400, { error: 'Mật khẩu hiện tại chưa đúng.' });
      const pw = String(b.pw || '');
      if (pw.length < 6) return send(400, { error: 'Mật khẩu cần có ít nhất 6 ký tự.' });
      u.salt = crypto.randomBytes(8).toString('hex'); u.hash = hashPw(pw, u.salt);
      await cmd(db, ['HSET', K.users, u.email, JSON.stringify(u)]);
      return send(200, { ok: true });
    }

    // ===== Khu Quản lý (cần mã quản lý) =====
    if (act === 'mstatus') {
      const [has, on] = await Promise.all([cmd(db, ['GET', K.mcode]), cmd(db, ['GET', K.mgr + b.token])]);
      return send(200, { has: !!has, on: !!on });
    }
    if (act === 'munlock') {
      const code = String(b.code || '').trim();
      const cur = await cmd(db, ['GET', K.mcode]);
      if (!cur) {
        if (!/^[A-Za-z0-9-]{4,30}$/.test(code)) return send(400, { error: 'Mã quản lý chỉ gồm chữ cái không dấu, số hoặc dấu gạch ngang, dài 4 đến 30 ký tự.' });
        await cmd(db, ['SET', K.mcode, code]);
        await addLog(db, u, [{ a: 'mcode' }]).catch(() => {});
      } else {
        const f = Number(await cmd(db, ['INCR', K.mfail + b.token]));
        if (f === 1) await cmd(db, ['EXPIRE', K.mfail + b.token, 600]);
        if (f > 10) return send(429, { error: 'Nhập sai quá nhiều lần. Hãy thử lại sau 10 phút.' });
        if (!safeEq(code, cur)) return send(403, { error: 'Mã quản lý chưa đúng.' });
        await cmd(db, ['DEL', K.mfail + b.token]);
      }
      await cmd(db, ['SET', K.mgr + b.token, '1', 'EX', MGR_SEC]);
      return send(200, { ok: true });
    }
    if (act === 'mlock') { await cmd(db, ['DEL', K.mgr + b.token]); return send(200, { ok: true }); }

    const MGR_ACTS = ['msetcode', 'users', 'uset', 'upw', 'udel', 'baks', 'bakget', 'restore', 'logs'];
    if (MGR_ACTS.indexOf(act) > -1) {
      if (!(await cmd(db, ['GET', K.mgr + b.token]))) return send(403, { error: 'mgr' });

      if (act === 'msetcode') {
        const code = String(b.code || '').trim();
        if (!/^[A-Za-z0-9-]{4,30}$/.test(code)) return send(400, { error: 'Mã quản lý chỉ gồm chữ cái không dấu, số hoặc dấu gạch ngang, dài 4 đến 30 ký tự.' });
        await cmd(db, ['SET', K.mcode, code]);
        await addLog(db, u, [{ a: 'mcode' }]);
        return send(200, { ok: true });
      }
      if (act === 'users') {
        const arr = (await cmd(db, ['HGETALL', K.users])) || [];
        const list = [];
        for (let i = 0; i < arr.length; i += 2) {
          try { const x = JSON.parse(arr[i + 1]); list.push({ email: x.email, name: x.name, role: x.role, locked: !!x.locked, at: x.at || 0 }); } catch (e) { /* bỏ qua */ }
        }
        list.sort((p, q) => p.at - q.at);
        return send(200, { users: list, me: u.email });
      }
      if (act === 'uset' || act === 'upw' || act === 'udel') {
        const em = String(b.email || '').trim().toLowerCase();
        const raw = await cmd(db, ['HGET', K.users, em]);
        if (!raw) return send(404, { error: 'Không tìm thấy tài khoản.' });
        const x = JSON.parse(raw);
        if (act === 'udel') {
          if (em === u.email) return send(400, { error: 'Không thể xóa tài khoản đang dùng.' });
          await cmd(db, ['HDEL', K.users, em]);
          await addLog(db, u, [{ a: 'u-', x: x.name, f: em }]);
          return send(200, { ok: true });
        }
        if (act === 'upw') {
          const pw = String(b.pw || '');
          if (pw.length < 6) return send(400, { error: 'Mật khẩu cần có ít nhất 6 ký tự.' });
          x.salt = crypto.randomBytes(8).toString('hex'); x.hash = hashPw(pw, x.salt);
          await cmd(db, ['HSET', K.users, em, JSON.stringify(x)]);
          await addLog(db, u, [{ a: 'upw', x: x.name }]);
          return send(200, { ok: true });
        }
        const logs = [];
        if (b.role === 'gv' || b.role === 'tg') { if (x.role !== b.role) logs.push({ a: 'urole', x: x.name, v: b.role }); x.role = b.role; }
        if (typeof b.locked === 'boolean') {
          if (b.locked && em === u.email) return send(400, { error: 'Không thể tự khóa tài khoản đang dùng.' });
          if (!!x.locked !== b.locked) logs.push({ a: b.locked ? 'ulock' : 'uunlock', x: x.name });
          x.locked = b.locked;
        }
        await cmd(db, ['HSET', K.users, em, JSON.stringify(x)]);
        await addLog(db, u, logs);
        return send(200, { ok: true });
      }
      if (act === 'baks') {
        let list = [];
        try { list = JSON.parse((await cmd(db, ['GET', K.baks])) || '[]'); } catch (e) { list = []; }
        return send(200, { baks: list });
      }
      if (act === 'bakget') {
        const d = String(b.d || '');
        if (!/^\d{4}-\d{2}-\d{2}$/.test(d)) return send(400, { error: 'd' });
        const raw = await cmd(db, ['GET', K.bak + d]);
        if (!raw) return send(404, { error: 'Không tìm thấy bản sao lưu này.' });
        return send(200, { data: JSON.parse(raw) });
      }
      if (act === 'restore') {
        let data = b.data, src = 'file';
        if (b.d) {
          const d = String(b.d);
          const raw = /^\d{4}-\d{2}-\d{2}$/.test(d) ? await cmd(db, ['GET', K.bak + d]) : null;
          if (!raw) return send(404, { error: 'Không tìm thấy bản sao lưu này.' });
          data = JSON.parse(raw); src = d;
        }
        if (!data || typeof data !== 'object' || !Array.isArray(data.students)) return send(400, { error: 'File sao lưu không hợp lệ.' });
        const r = await withLock(db, async () => {
          const oldRaw = await cmd(db, ['GET', K.data]);
          try { await dailyBackup(db, oldRaw); } catch (e) { /* bỏ qua */ }
          await cmd(db, ['SET', K.data, JSON.stringify(data)]);
          const rev = await cmd(db, ['INCR', K.rev]);
          await addLog(db, u, [{ a: 'restore', d: src }]);
          return { rev: Number(rev) };
        });
        if (r.busy) return send(503, { error: 'busy' });
        return send(200, { rev: r.rev, data });
      }
      if (act === 'logs') {
        const from = Math.max(0, parseInt(b.from, 10) || 0);
        const arr = (await cmd(db, ['LRANGE', K.log, from, from + 299])) || [];
        const logs = [];
        arr.forEach((s) => { try { logs.push(JSON.parse(s)); } catch (e) { /* bỏ qua */ } });
        return send(200, { logs, more: arr.length === 300 });
      }
    }

    return send(400, { error: 'act' });
  } catch (e) {
    return send(500, { error: 'server', detail: String(e.message || e).slice(0, 200) });
  }
};
