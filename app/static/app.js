/* Replication Lab frontend, vanilla JS, no build step.
   Talks to the /lab/* endpoints (app/lab.py) which run against the real Postgres cluster. */
'use strict';
const $ = (s, el = document) => el.querySelector(s);
const $$ = (s, el = document) => [...el.querySelectorAll(s)];
const fmtN = n => Number(n || 0).toLocaleString();
const fmtB = b => {
  b = Number(b || 0);
  if (b < 1024) return b + ' B';
  const u = ['KB', 'MB', 'GB']; let i = -1;
  do { b /= 1024; i++; } while (b >= 1024 && i < 2);
  return b.toFixed(b < 10 ? 1 : 0) + ' ' + u[i];
};
const clamp = (v, a, b) => Math.max(a, Math.min(b, v));
const css = n => getComputedStyle(document.documentElement).getPropertyValue(n).trim();
const COL = { wal: css('--wal'), write: css('--write'), fresh: css('--fresh'), stale: css('--stale'), fall: css('--fall'), accent: css('--accent'), bad: css('--bad') };
const NODE_COLORS = ['#3ddc97', '#4cc9f0', '#ffc145', '#b388ff', '#ff7a59'];

/* ------------------------------------------------------------------ state */
const S = {
  topo: null, replicaIds: [], lastLsn: null, durability: 'async',
  running: false, busy: false, polling: false, lagHist: [],
  dist: {}, totalReads: 0, totalStale: 0, totalFallback: 0, lastRps: 0,
};

async function api(path, opts = {}) {
  const r = await fetch(path, { headers: { 'Content-Type': 'application/json' }, ...opts });
  if (!r.ok) {
    let m; try { m = (await r.json()).detail; } catch { /* ignore */ }
    throw new Error(m || r.statusText);
  }
  return r.json();
}
const post = (p, body) => api(p, { method: 'POST', body: JSON.stringify(body || {}) });

/* -------------------------------------------------------------------- log */
function log(msg, cls = '') {
  const el = document.createElement('div');
  const t = new Date().toLocaleTimeString([], { hour12: false });
  el.innerHTML = `<span class="ts">${t}</span><span class="${cls}">${msg}</span>`;
  const box = $('#log'); box.prepend(el);
  while (box.children.length > 120) box.lastChild.remove();
}

/* ------------------------------------------------------------ explanations */
const DUR_TEXT = {
  async: '<b>async</b>: primary acknowledges as soon as the commit is in its own WAL buffer. Fastest. A crash can lose it and replicas are always a little behind.',
  sync: '<b>sync</b> (<code>on</code>): commit waits until a standby has <i>flushed</i> the WAL to disk. Survives primary loss, but the standby may not have <i>applied</i> it yet.',
  semi_sync: '<b>remote_apply</b>: commit waits until a standby has <i>applied</i> the change, so reads on that standby see it. Slowest, and blocks if that standby stops replaying.',
};
const STRAT_TEXT = {
  round_robin: 'Each read goes to the next replica. Offloads the leader, but a replica that is behind returns <b>stale</b> data.',
  ryw: 'The router holds the request until the chosen replica has replayed up to the client\'s LSN token, tries the other replica, then falls back to the leader. No stale reads, at some latency cost.',
  primary: 'Always the leader. Always fresh, but every read competes with writes on one machine.',
};
function refreshExplain() {
  $('#dur-explain').innerHTML = DUR_TEXT[S.durability];
  $('#strat-explain').innerHTML = STRAT_TEXT[$('#strategy').value];
}

/* ======================================================================
   STAGE (canvas animation)
   ====================================================================== */
const cv = $('#stage'), ctx = cv.getContext('2d');
let W = 0, H = 0;
const pos = {};
const pulse = {};
const packets = [];
const clientDots = Array.from({ length: 70 }, () => ({ a: Math.random() * 6.28, r: 10 + Math.random() * 46, s: .2 + Math.random() * .6, glow: 0 }));
let clientActivity = 0;

function resize() {
  const r = cv.getBoundingClientRect(), d = window.devicePixelRatio || 1;
  cv.width = r.width * d; cv.height = r.height * d; W = r.width; H = r.height;
  ctx.setTransform(d, 0, 0, d, 0, 0);
  layout();
  const lc = $('#lagchart'), lr = lc.getBoundingClientRect();
  lc.width = lr.width * d; lc.height = 150 * d;
  drawLag();
}
function layout() {
  pos.client = { x: W * .09, y: H * .44 };
  pos.router = { x: W * .29, y: H * .44 };
  pos.primary = { x: W * .68, y: H * .2 };
  const ids = S.replicaIds, n = ids.length;
  ids.forEach((id, i) => { pos[id] = { x: W * (n > 1 ? .5 + .38 * i / (n - 1) : .68), y: H * .7 }; });
}
window.addEventListener('resize', resize);

function pathLen(p) { let L = 0; for (let i = 1; i < p.length; i++) L += Math.hypot(p[i].x - p[i - 1].x, p[i].y - p[i - 1].y); return L; }
function pointAt(p, t) {
  const L = pathLen(p); let d = t * L;
  for (let i = 1; i < p.length; i++) {
    const seg = Math.hypot(p[i].x - p[i - 1].x, p[i].y - p[i - 1].y);
    if (d <= seg || i === p.length - 1) { const k = seg ? clamp(d / seg, 0, 1) : 1; return { x: p[i - 1].x + (p[i].x - p[i - 1].x) * k, y: p[i - 1].y + (p[i].y - p[i - 1].y) * k }; }
    d -= seg;
  }
  return p[p.length - 1];
}
function addPacket(path, o = {}) {
  if (packets.length > 450) return;
  const L = pathLen(path) || 1;
  packets.push({
    path, t: 0, v: (o.pxs || 380) / L, color: o.color || COL.wal, r: o.r || 3.2, delay: o.delay || 0,
    wal: o.wal || null, stall: .6 + Math.random() * .12, midFrac: o.midFrac ?? null, midNode: o.midNode || null, onDone: o.onDone || null, midDone: false,
  });
}
const P = id => pos[id];
const fx = {
  spawnWal(n) {
    for (const id of S.replicaIds) {
      const st = S.topo?.replicas?.[id]; if (!st || st.status !== 'up') continue;
      for (let i = 0; i < n; i++) addPacket([P('primary'), P(id)], { color: COL.wal, r: 2.8, delay: Math.random() * .9, wal: id, pxs: 240 });
    }
  },
  write(count) {
    clientActivity = 1;
    const k = clamp(Math.ceil(Math.log2(count + 1)), 1, 8);
    for (let i = 0; i < k; i++) {
      addPacket([P('client'), P('router'), P('primary')], { color: COL.write, delay: i * .06, midNode: 'primary', midFrac: .98,
        onDone: () => { pulse.primary = 1; if (i === 0) fx.spawnWal(clamp(Math.ceil(count / 40) + 2, 3, 22)); } });
    }
  },
  read(node, color, n = 1) {
    clientActivity = 1;
    for (let i = 0; i < n; i++) {
      const back = [P('client'), P('router'), P(node), P('router'), P('client')];
      const L = pathLen(back), first = pathLen(back.slice(0, 3));
      addPacket(back, { color, r: 2.8, delay: Math.random() * .45, midFrac: first / L, midNode: node });
    }
  },
};

function updatePackets(dt) {
  for (let i = packets.length - 1; i >= 0; i--) {
    const p = packets[i];
    if (p.delay > 0) { p.delay -= dt; continue; }
    let max = 1;
    if (p.wal) { const st = S.topo?.replicas?.[p.wal]; if (st?.paused) max = p.stall; }
    p.t = Math.min(p.t + p.v * dt, max);
    if (p.midNode && !p.midDone && p.t >= p.midFrac) { p.midDone = true; pulse[p.midNode] = 1; }
    if (p.t >= 1) {
      if (p.wal) pulse[p.wal] = 1;
      p.onDone && p.onDone(); packets.splice(i, 1);
    }
  }
  for (const k in pulse) pulse[k] = Math.max(0, pulse[k] - dt * 2.4);
  clientActivity = Math.max(0, clientActivity - dt * .8);
}

function rr(x, y, w, h, r) { ctx.beginPath(); ctx.roundRect ? ctx.roundRect(x, y, w, h, r) : ctx.rect(x, y, w, h); }
function link(a, b, color, dash, alpha = .35) {
  ctx.save(); ctx.strokeStyle = color; ctx.globalAlpha = alpha; ctx.lineWidth = 1.5; ctx.setLineDash(dash || []);
  ctx.beginPath(); ctx.moveTo(a.x, a.y); ctx.lineTo(b.x, b.y); ctx.stroke(); ctx.restore();
}
function dbIcon(x, y, s, color) {
  ctx.save(); ctx.strokeStyle = color; ctx.fillStyle = color + '22'; ctx.lineWidth = 2;
  const w = s, h = s * .85;
  ctx.beginPath(); ctx.ellipse(x, y - h / 2, w, w * .3, 0, 0, 6.29); ctx.fill(); ctx.stroke();
  ctx.beginPath(); ctx.moveTo(x - w, y - h / 2); ctx.lineTo(x - w, y + h / 2); ctx.moveTo(x + w, y - h / 2); ctx.lineTo(x + w, y + h / 2); ctx.stroke();
  ctx.beginPath(); ctx.ellipse(x, y, w, w * .3, 0, 0, Math.PI); ctx.stroke();
  ctx.beginPath(); ctx.ellipse(x, y + h / 2, w, w * .3, 0, 0, Math.PI); ctx.stroke();
  ctx.restore();
}
function text(s, x, y, o = {}) {
  ctx.save(); ctx.fillStyle = o.color || '#e6ebf5'; ctx.font = `${o.w || 500} ${o.size || 12}px Inter,system-ui,sans-serif`; ctx.textAlign = o.align || 'center'; ctx.fillText(s, x, y); ctx.restore();
}
function ring(x, y, r, frac, color, dashed) {
  ctx.save(); ctx.lineWidth = 4; ctx.strokeStyle = '#1b2740'; ctx.beginPath(); ctx.arc(x, y, r, 0, 6.29); ctx.stroke();
  if (frac > 0) { ctx.strokeStyle = color; ctx.lineCap = 'round'; if (dashed) ctx.setLineDash([6, 5]); ctx.beginPath(); ctx.arc(x, y, r, -Math.PI / 2, -Math.PI / 2 + 6.283 * frac); ctx.stroke(); }
  ctx.restore();
}
function glow(x, y, r, color, a) {
  const g = ctx.createRadialGradient(x, y, r * .3, x, y, r * 2.4);
  g.addColorStop(0, color + Math.round(clamp(a, 0, 1) * 255).toString(16).padStart(2, '0')); g.addColorStop(1, color + '00');
  ctx.fillStyle = g; ctx.beginPath(); ctx.arc(x, y, r * 2.4, 0, 6.29); ctx.fill();
}

let lastT = performance.now();
function frame(now) {
  const dt = Math.min(.05, (now - lastT) / 1000); lastT = now;
  updatePackets(dt);
  ctx.clearRect(0, 0, W, H);
  const T = S.topo, ids = S.replicaIds;

  // links
  link(P('client'), P('router'), '#6aa5ff', [], .25);
  link(P('router'), P('primary'), COL.write, [4, 5], .25);
  ids.forEach(id => {
    link(P('router'), P(id), COL.fresh, [4, 5], .22);
    const st = T?.replicas?.[id];
    link(P('primary'), P(id), st?.paused ? COL.stale : COL.wal, st?.paused ? [2, 6] : [], .4);
  });

  // clients cloud
  const c = P('client'), t = now / 1000;
  const users = T?.primary?.rows || 0;
  clientDots.forEach(d => {
    const a = d.a + t * d.s * .4, x = c.x + Math.cos(a) * d.r, y = c.y + Math.sin(a * 1.3) * d.r * .9;
    ctx.fillStyle = `rgba(106,165,255,${.25 + clientActivity * .6})`; ctx.beginPath(); ctx.arc(x, y, 1.8 + clientActivity * 1, 0, 6.29); ctx.fill();
  });
  text('Clients', c.x, c.y + 56, { size: 13, w: 600 });
  text(users ? fmtN(users) + ' users' : 'no users yet', c.x, c.y + 72, { color: '#8a97b0', size: 11 });

  // router
  const r = P('router');
  glow(r.x, r.y, 20, '#6aa5ff', .15 + pulse.router * .3 || .15);
  ctx.save(); ctx.strokeStyle = '#6aa5ff'; ctx.fillStyle = '#6aa5ff22'; ctx.lineWidth = 2; rr(r.x - 30, r.y - 22, 60, 44, 10); ctx.fill(); ctx.stroke(); ctx.restore();
  text('API', r.x, r.y + 4, { w: 700 }); text('read router', r.x, r.y + 42, { color: '#8a97b0', size: 11 });

  // primary
  const p = P('primary'), pst = T?.primary, pOk = pst?.status === 'up';
  const pc = pOk ? COL.accent : COL.bad;
  glow(p.x, p.y, 36, pc, .12 + (pulse.primary || 0) * .35);
  ring(p.x, p.y, 42 + (pulse.primary || 0) * 3, 1, pc);
  dbIcon(p.x, p.y, 20, pc);
  text('PRIMARY · LEADER', p.x, p.y - 58, { w: 700, size: 12, color: pc });
  text(pOk ? 'LSN ' + pst.lsn : 'unreachable', p.x, p.y + 64, { color: '#8a97b0', size: 11 });
  if (pOk) text(fmtN(pst.rows) + ' rows · ' + fmtN(pst.writes) + ' updates', p.x, p.y + 79, { color: '#8a97b0', size: 11 });

  // replicas
  ids.forEach((id, i) => {
    const q = P(id), st = T?.replicas?.[id], col = NODE_COLORS[i % NODE_COLORS.length];
    const down = !st || st.status !== 'up', paused = st?.paused;
    const lag = st?.lag_bytes || 0, frac = clamp(Math.log10(1 + lag) / 7, 0, 1);
    const rc = down ? COL.bad : paused ? COL.stale : col;
    glow(q.x, q.y, 32, rc, .1 + (pulse[id] || 0) * .35);
    ring(q.x, q.y, 38 + (pulse[id] || 0) * 3, down ? 1 : lag ? Math.max(.05, frac) : 1, lag > 1e6 ? COL.bad : lag ? COL.stale : col, paused);
    dbIcon(q.x, q.y, 17, rc);
    text(`REPLICA · ${id}`, q.x, q.y - 54, { w: 700, size: 12, color: rc });
    if (down) text('unreachable', q.x, q.y + 60, { color: COL.bad, size: 11 });
    else {
      text(paused ? '⏸ replay paused' : lag ? 'catching up' : 'in sync', q.x, q.y + 58, { color: paused ? COL.stale : lag ? COL.stale : COL.fresh, size: 11, w: 600 });
      text(`lag ${fmtB(lag)} · ${fmtN(st.rows)} rows`, q.x, q.y + 73, { color: '#8a97b0', size: 11 });
      if (st.lag_writes) text(`${fmtN(st.lag_writes)} updates missing`, q.x, q.y + 88, { color: COL.stale, size: 11 });
    }
  });

  // packets
  ctx.save();
  for (const k of packets) {
    if (k.delay > 0) continue;
    const q = pointAt(k.path, k.t);
    ctx.shadowColor = k.color; ctx.shadowBlur = 9; ctx.fillStyle = k.color;
    ctx.beginPath(); ctx.arc(q.x, q.y, k.r, 0, 6.29); ctx.fill();
  }
  ctx.restore();
  requestAnimationFrame(frame);
}

/* ======================================================================
   LAG CHART
   ====================================================================== */
function drawLag() {
  const c = $('#lagchart'), g = c.getContext('2d'), d = window.devicePixelRatio || 1;
  const w = c.width / d, h = c.height / d; g.setTransform(d, 0, 0, d, 0, 0); g.clearRect(0, 0, w, h);
  const ids = S.replicaIds, hist = S.lagHist;
  let max = 1024; hist.forEach(s => ids.forEach(i => max = Math.max(max, s[i] || 0)));
  const padL = 46, padB = 18, pw = w - padL - 6, ph = h - padB - 8;
  g.font = '10px system-ui'; g.fillStyle = '#5d6b86'; g.strokeStyle = '#1b2740'; g.lineWidth = 1;
  for (let i = 0; i <= 3; i++) {
    const y = 6 + ph * i / 3; g.beginPath(); g.moveTo(padL, y); g.lineTo(w - 4, y); g.stroke();
    g.textAlign = 'right'; g.fillText(fmtB(max * (1 - i / 3)), padL - 6, y + 3);
  }
  const N = 90;
  ids.forEach((id, k) => {
    const col = NODE_COLORS[k % NODE_COLORS.length];
    g.strokeStyle = col; g.lineWidth = 2; g.beginPath();
    hist.forEach((s, i) => {
      const x = padL + pw * (i + N - hist.length) / (N - 1), y = 6 + ph * (1 - (s[id] || 0) / max);
      i ? g.lineTo(x, y) : g.moveTo(x, y);
    });
    g.stroke();
    g.fillStyle = col; g.textAlign = 'left'; g.fillRect(padL + k * 92, h - 11, 8, 8); g.fillStyle = '#8a97b0'; g.fillText(id, padL + k * 92 + 12, h - 4);
  });
  if (!hist.length) { g.fillStyle = '#5d6b86'; g.textAlign = 'center'; g.fillText('waiting for data…', w / 2, h / 2); }
}

/* ======================================================================
   NODE CARDS / DISTRIBUTION
   ====================================================================== */
function renderNodes() {
  const T = S.topo; if (!T) return;
  const p = T.primary; let html = '';
  if (p.status === 'up') {
    const streams = (p.streams || []).map(s => `<span class="tag ${s.sync_state === 'sync' ? 'ok' : ''}">${s.application_name}: ${s.state}/${s.sync_state}</span>`).join(' ');
    html += `<div class="node leader"><h3>primary <span class="tag">leader</span></h3><div class="kv">
      <span>WAL position</span><span>${p.lsn}</span><span>users</span><span>${fmtN(p.rows)}</span>
      <span>updates applied</span><span>${fmtN(p.writes)}</span><span>database size</span><span>${fmtB(p.size_bytes)}</span></div>
      <div style="margin-top:8px;display:flex;gap:4px;flex-wrap:wrap">${streams || '<span class="hint">no standbys attached</span>'}</div></div>`;
  } else html += `<div class="node leader"><h3>primary <span class="tag bad">down</span></h3><div class="hint">${p.error || ''}</div></div>`;
  S.replicaIds.forEach(id => {
    const r = T.replicas[id];
    if (!r || r.status !== 'up') { html += `<div class="node"><h3>${id} <span class="tag bad">down</span></h3><div class="hint">${r?.error || ''}</div></div>`; return; }
    const tag = r.paused ? '<span class="tag warn">replay paused</span>' : r.lag_bytes ? '<span class="tag warn">catching up</span>' : '<span class="tag ok">in sync</span>';
    html += `<div class="node"><h3>${id} ${tag}</h3><div class="kv">
      <span>received WAL</span><span>${r.recv_lsn}</span><span>replayed WAL</span><span>${r.replay_lsn}</span>
      <span>replay lag</span><span>${fmtB(r.lag_bytes)}</span><span>users</span><span>${fmtN(r.rows)}</span>
      <span>updates applied</span><span>${fmtN(r.writes)}</span><span>updates missing</span><span style="color:${r.lag_writes ? COL.stale : 'inherit'}">${fmtN(r.lag_writes)}</span></div></div>`;
  });
  $('#nodes').innerHTML = html;
}
function renderToggles() {
  const T = S.topo; if (!T) return;
  const key = S.replicaIds.map(i => i + (T.replicas[i]?.paused ? 'P' : 'R')).join();
  const box = $('#replica-toggles'); if (box.dataset.key === key) return; box.dataset.key = key;
  box.innerHTML = S.replicaIds.map(id => {
    const paused = T.replicas[id]?.paused;
    return `<div class="toggle ${paused ? 'paused' : ''}"><span>${id} <small style="color:var(--muted)">${paused ? '· replay paused' : '· replaying'}</small></span>
      <button data-rep="${id}" data-act="${paused ? 'resume' : 'pause'}">${paused ? '▶ Resume' : '⏸ Pause replay'}</button></div>`;
  }).join('');
}
function renderDist() {
  const nodes = ['primary', ...S.replicaIds], tot = Math.max(1, S.totalReads);
  $('#dist').innerHTML = nodes.map((n, i) => {
    const d = S.dist[n] || { reads: 0, stale: 0, lat: 0, latN: 0 };
    const col = n === 'primary' ? COL.accent : NODE_COLORS[(i - 1) % NODE_COLORS.length];
    const fresh = d.reads - d.stale;
    return `<div class="bar"><span>${n}</span><div class="track"><div class="fill" style="width:${fresh / tot * 100}%;background:${col}"></div><div class="fill" style="width:${d.stale / tot * 100}%;background:${COL.stale}"></div></div>
      <span class="num">${fmtN(d.reads)} · ${d.latN ? (d.lat / d.latN).toFixed(1) : '–'} ms${d.stale ? ` · <b style="color:${COL.stale}">${fmtN(d.stale)} stale</b>` : ''}</span></div>`;
  }).join('');
  if (S.totalReads) {
    const pct = (S.totalStale / S.totalReads * 100).toFixed(2);
    $('#sim-summary').innerHTML = `<b>${fmtN(S.totalReads)}</b> reads · <b style="color:${S.totalStale ? COL.stale : COL.fresh}">${pct}% stale</b>` +
      (S.totalFallback ? ` · <b style="color:${COL.fall}">${fmtN(S.totalFallback)}</b> served by leader as fallback` : '') + (S.lastRps ? ` · ~${fmtN(S.lastRps)} reads/s` : '');
  }
}
function absorbSim(res) {
  S.totalReads += res.total; S.totalStale += res.stale; S.totalFallback += res.fallbacks;
  for (const [n, v] of Object.entries(res.per_node)) {
    const d = S.dist[n] ||= { reads: 0, stale: 0, lat: 0, latN: 0 };
    d.reads += v.reads; d.stale += v.stale; d.lat += v.avg_ms * v.reads; d.latN += v.reads;
    if (v.reads) {
      const sample = clamp(Math.ceil(Math.log2(v.reads + 1)) + 1, 1, 9);
      const staleN = Math.round(sample * v.stale / v.reads);
      const normalCol = res.strategy === 'ryw' && n === 'primary' ? COL.fall : COL.fresh;
      fx.read(n, normalCol, sample - staleN); if (staleN) fx.read(n, COL.stale, staleN);
    }
  }
  S.lastRps = Math.round(res.total / (res.elapsed_ms / 1000));
  renderDist();
}

/* ======================================================================
   TRACE
   ====================================================================== */
function renderTrace(r) {
  const cls = r.fallback_to_primary ? 'fall' : r.stale ? 'stale' : 'fresh';
  const label = r.fallback_to_primary ? 'Fell back to leader' : r.stale ? 'STALE read' : 'Fresh read';
  const u = r.user;
  const stepCls = s => /caught up|query|respond/.test(s.event) && !/STALE/.test(s.detail) ? 'good' : /stale|STALE/.test(s.event + s.detail) ? 'warn' : /fallback/.test(s.event) ? 'fall' : '';
  $('#trace').classList.remove('empty');
  $('#trace').innerHTML = `
    <div class="verdict ${cls}"><span>${label}</span><span>${r.served_by} · ${r.latency_ms} ms</span></div>
    <div class="userbox">${u ? `user #${u.id} · ${u.name}<br>balance ${u.balance} · version ${u.version}` + (r.stale ? ` <b style="color:${COL.stale}">(primary has v${r.primary_version})</b>` : '') : 'user not found'}
      ${r.node_replay_lsn ? `<br>replica replay LSN ${r.node_replay_lsn}` : ''}${r.token_lsn ? `<br>token LSN ${r.token_lsn}` : ''}</div>` +
    r.steps.map(s => `<div class="step ${stepCls(s)}"><span class="t">${s.t_ms.toFixed(1)}ms</span><div><b>${s.event}</b> <span class="node-n">${s.node}</span><span class="d">${s.detail}</span></div></div>`).join('');
}

/* ======================================================================
   ACTIONS
   ====================================================================== */
const act = {
  async seed(n) {
    log(`Inserting ${fmtN(n)} users on the primary…`);
    const t0 = performance.now();
    try {
      const r = await post('/lab/seed', { users: n });
      S.lastLsn = r.lsn; fx.write(n * 4);
      log(`Inserted ${fmtN(r.inserted)} users in ${fmtN(r.elapsed_ms)} ms, generated ${fmtB(r.wal_bytes)} of WAL. Total ${fmtN(r.total_users)}.`, 'g');
      log('Replicas now stream and replay that WAL. Watch their row counts.', '');
    } catch (e) { log('Seed failed: ' + e.message, 'e'); }
    poll();
  },
  async write(count, userId, hot) {
    const body = { durability_mode: S.durability, hot_set: hot ?? +$('#hot').value };
    if (userId) body.user_id = userId; else body.count = count;
    fx.write(userId ? 1 : count);
    try {
      const r = await post('/lab/write', body);
      if (r.blocked) { log(`${r.mode} write BLOCKED: ${r.message}`, 'e'); return r; }
      S.lastLsn = r.lsn;
      log(`${r.mode} write: ${fmtN(r.updated)} row(s) committed in ${r.commit_ms} ms → LSN ${r.lsn}`, 'g');
      return r;
    } catch (e) { log('Write failed: ' + e.message, 'e'); }
  },
  async pause(id, action) {
    try { await post(`/lab/replica/${id}/replay`, { action }); log(`${id}: WAL replay ${action}d`, action === 'pause' ? 'w' : 'g'); }
    catch (e) { log(`${id}: ${e.message}`, 'e'); }
    poll();
  },
  async reads(count, strategy, hot) {
    try {
      const res = await post('/lab/simulate/reads', { count, strategy, hot_set: hot ?? +$('#hot').value });
      absorbSim(res);
      log(`${fmtN(res.total)} reads via ${strategy}: ${res.stale} stale` + (res.fallbacks ? `, ${fmtN(res.fallbacks)} fell back to leader` : '') + ` (${res.elapsed_ms} ms)`, res.stale ? 'w' : 'g');
      return res;
    } catch (e) { log('Reads failed: ' + e.message, 'e'); }
  },
  async trace(id) {
    const strat = $('#strategy').value;
    const q = new URLSearchParams({ strategy: strat });
    if (strat === 'ryw' && $('#use-token').checked && S.lastLsn) q.set('token_lsn', S.lastLsn);
    try {
      const r = await api(`/lab/read/${id}?` + q);
      renderTrace(r);
      fx.read(r.served_by, r.fallback_to_primary ? COL.fall : r.stale ? COL.stale : COL.fresh, 3);
      log(`GET user ${id} → ${r.served_by} (${r.latency_ms} ms)` + (r.stale ? ' STALE' : ''), r.stale ? 'w' : '');
    } catch (e) { log('Read failed: ' + e.message, 'e'); }
  },
};

/* ------------------------------------------------------------ workload */
async function workloadTick() {
  if (!S.running || S.busy) return; S.busy = true;
  const rps = +$('#rps').value, wps = +$('#wps').value, strat = $('#strategy').value, hot = +$('#hot').value;
  const tasks = [];
  if (wps > 0) tasks.push(post('/lab/write', { count: Math.max(1, Math.round(wps / 2)), hot_set: hot, durability_mode: S.durability })
    .then(r => { if (r.blocked) { log(`workload write blocked (${r.mode})`, 'e'); } else { S.lastLsn = r.lsn; fx.write(r.updated); } }).catch(e => log('write: ' + e.message, 'e')));
  tasks.push(post('/lab/simulate/reads', { count: Math.round(rps / 2), strategy: strat, hot_set: hot })
    .then(absorbSim).catch(e => { log('reads: ' + e.message, 'e'); stopWorkload(); }));
  await Promise.all(tasks); S.busy = false;
}
let wlTimer = null;
function startWorkload() { S.running = true; $('#btn-load').textContent = '■ Stop workload'; $('#btn-load').classList.add('running'); wlTimer = setInterval(workloadTick, 500); log('Workload started', 'g'); }
function stopWorkload() { S.running = false; clearInterval(wlTimer); $('#btn-load').textContent = '▶ Start live workload'; $('#btn-load').classList.remove('running'); log('Workload stopped'); }

/* ------------------------------------------------------------- polling */
async function poll() {
  if (S.polling) return; S.polling = true;
  try {
    const T = await api('/lab/topology');
    S.topo = T;
    const ids = Object.keys(T.replicas);
    if (ids.join() !== S.replicaIds.join()) { S.replicaIds = ids; layout(); renderDist(); }
    S.lagHist.push(Object.fromEntries(ids.map(i => [i, T.replicas[i].lag_bytes || 0]))); if (S.lagHist.length > 90) S.lagHist.shift();
    $('#conn').className = 'pill'; $('#conn span').textContent = 'connected to cluster';
    renderNodes(); renderToggles(); drawLag();
  } catch (e) {
    $('#conn').className = 'pill bad'; $('#conn span').textContent = 'API unreachable';
  }
  S.polling = false;
}

/* ======================================================================
   LESSONS
   ====================================================================== */
const sleep = ms => new Promise(r => setTimeout(r, ms));
function setHot(v) { $('#hot').value = v; $('#hot-val').textContent = v; }
function setStrat(v) { $('#strategy').value = v; refreshExplain(); }
function setDur(v) { S.durability = v; $$('#seg-durability button').forEach(b => b.classList.toggle('on', b.dataset.v === v)); refreshExplain(); }
const r1 = () => S.replicaIds[0], r2 = () => S.replicaIds[1] || S.replicaIds[0];
const LESSONS = [
  { title: '1 · Watch the WAL flow', body: `<p>Every change on the leader is appended to the <b>Write-Ahead Log (WAL)</b>. Standbys connect, receive WAL bytes over a stream, and <i>replay</i> them. The LSN is a byte offset into that log.</p>
    <p class="why">Seed 100k users: the leader writes once, each replica receives the same bytes and rebuilds the rows.</p>`,
    btns: [['Add 100k users', () => act.seed(100000)]] },
  { title: '2 · Replication lag → stale reads', body: `<p>Replication is asynchronous, so a replica can be behind. We simulate a slow standby by <b>pausing replay</b> (WAL still arrives, it just isn't applied).</p>
    <ol><li>Pause the first replica</li><li>Update 200 hot users</li><li>Read 1,500 times round-robin: reads that land on the paused replica are stale</li></ol>`,
    btns: [['1 · Pause ' + 'replica', async () => act.pause(r1(), 'pause')],
      ['2 · Write 200 hot updates', async () => { setHot(50); await act.write(200, null, 50); }],
      ['3 · Read ×1500 round-robin', async () => { setHot(50); setStrat('round_robin'); await act.reads(1500, 'round_robin', 50); }]] },
  { title: '3 · Fix it with read-your-writes', body: `<p>The write response carries the commit <b>LSN</b>. The client sends it back as <code>X-Replication-LSN</code>. The router only reads from a replica whose replay position ≥ that LSN, otherwise it tries another one, then the leader.</p>
    <p class="why">Keep the replica paused from lesson 2 and run this: stale reads drop to zero, and some reads are served by the leader instead.</p>`,
    btns: [['Read ×1500 with LSN token', async () => { setStrat('ryw'); await act.reads(1500, 'ryw', 50); }],
      ['Trace one user', async () => { setStrat('ryw'); await act.write(0, 1); $('#user-id-read').value = 1; await act.trace(1); }],
      ['Resume replica', async () => act.pause(r1(), 'resume')]] },
  { title: '4 · Durability vs latency', body: `<p>The primary is configured with <code>synchronous_standby_names = 'FIRST 1 (replica_1, replica_2)'</code>. So <b>replica_1</b> is the synchronous standby.</p>
    <ol><li>Pause replica_1's replay.</li><li><b>async</b> returns instantly.</li><li><b>sync</b> still works: the standby flushes WAL even while replay is paused.</li><li><b>remote_apply</b> hangs: it waits for replay. The UI gives up after 5 s.</li></ol>
    <p class="why">The stronger the guarantee, the more the leader's write availability depends on its followers.</p>`,
    btns: [['Pause replica_1', async () => act.pause('replica_1', 'pause')],
      ['async write', async () => { setDur('async'); await act.write(1, 1); }],
      ['sync write', async () => { setDur('sync'); await act.write(1, 1); }],
      ['remote_apply write (blocks)', async () => { setDur('semi_sync'); await act.write(1, 1); }],
      ['Resume replica_1', async () => { setDur('async'); await act.pause('replica_1', 'resume'); }]] },
  { title: '5 · Scale reads', body: `<p>Compare <b>Primary only</b> vs <b>Replicas</b> under the same load. Replicas split the read load, so the leader is left with the writes. Start the workload with 1,500+ reads/s and flip the strategy.</p>`,
    btns: [['Add 100k users', () => act.seed(100000)], ['Reads ×3000 primary', () => act.reads(3000, 'primary')], ['Reads ×3000 replicas', () => act.reads(3000, 'round_robin')]] },
];
function buildLessons() {
  const box = $('#lesson-body'); box.innerHTML = '';
  LESSONS.forEach(L => {
    const d = document.createElement('div'); d.className = 'lesson';
    d.innerHTML = `<h3>${L.title}</h3>${L.body}`;
    L.btns.forEach(([label, fn]) => {
      const b = document.createElement('button'); b.textContent = label;
      b.onclick = async () => { b.disabled = true; try { await fn(); } finally { b.disabled = false; poll(); } };
      d.appendChild(b);
    });
    box.appendChild(d);
  });
}

/* ======================================================================
   WIRING
   ====================================================================== */
function busy(btn, fn) { return async () => { btn.disabled = true; try { await fn(); } finally { btn.disabled = false; } }; }
$$('[data-seed]').forEach(b => b.onclick = busy(b, () => act.seed(+b.dataset.seed)));
$('#seed-custom-btn').onclick = busy($('#seed-custom-btn'), async () => { const n = +$('#seed-custom').value; if (n > 0) await act.seed(n); });
$('#btn-reset').onclick = async () => { if (!confirm('Delete all lab users on the primary? (replicates to replicas)')) return; await post('/lab/reset'); S.dist = {}; S.totalReads = S.totalStale = S.totalFallback = 0; renderDist(); log('All users deleted', 'w'); poll(); };
$('#seg-durability').onclick = e => { const b = e.target.closest('button'); if (b) setDur(b.dataset.v); };
$('#btn-write1').onclick = busy($('#btn-write1'), () => act.write(1, +$('#user-id-write').value || 1));
$('#btn-burst').onclick = busy($('#btn-burst'), () => act.write(+$('#burst-size').value || 1));
$('#replica-toggles').onclick = e => { const b = e.target.closest('button'); if (b) act.pause(b.dataset.rep, b.dataset.act); };
$('#btn-read').onclick = busy($('#btn-read'), () => act.trace(+$('#user-id-read').value || 1));
$('#strategy').onchange = refreshExplain;
$('#hot').oninput = e => $('#hot-val').textContent = e.target.value;
$('#rps').oninput = e => $('#rps-val').textContent = e.target.value;
$('#wps').oninput = e => $('#wps-val').textContent = e.target.value;
$('#btn-load').onclick = () => S.running ? stopWorkload() : startWorkload();
$('#btn-lessons').onclick = () => $('#lessons').classList.toggle('hidden');
$('#close-lessons').onclick = () => $('#lessons').classList.add('hidden');

buildLessons(); refreshExplain(); resize(); renderDist();
requestAnimationFrame(frame);
poll(); setInterval(poll, 800);
log('Lab ready. Start with “+10k” under Population, or open the Guided lessons.');
