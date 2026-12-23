// guard.js —— 总线防呆与自主止血（v0.4 追加层，2026-11-17）
// 目标：把"呆瓜事件"在投递前拦掉，而不是等额度烧完再人工排查。
// 五条通用规则（与具体 agent / 具体 bug 无关）：
//   1 self_loop   发件人=收件人（或发给自己的身份）→ 不投递
//   2 error_replay 正文命中失败回执特征（429/quota/compaction/无输出/无回应…）→ 永不投递
//   3 rate        单源在窗口内超阈值 → 熔断该源一段时间，其它源不受影响
//   4 duplicate   同源窗口内重复同一内容 → 只放行第一条
//   5 global      总线整体速率超限 → 激活全局闸，优先掐非人工源
// 被拦消息一律写 data/deadletter.jsonl（原文全量），熔断/恢复写 audit.jsonl，绝不静默丢弃。
// ZG-1209-02：content 可能是机密报文对象；闸门用 JSON 文本视图判定与留痕，不解析 payload 语义。
// 自治边界：只停不加、只隔离不删、只影响单源、可一键恢复、全程留痕（见 docs/自治边界_工作台止血_20261117.md）。

const fs = require('fs');
const path = require('path');
const crypto = require('crypto');
const http = require('http');

const ALERT_URL = process.env.GUARD_ALERT_URL || 'http://127.0.0.1:3912/alert';
const ALERT_RELAY_URL = ALERT_URL.replace(/\/alert$/, '/relay');

function envNum(name, dflt) {
  const v = Number(process.env[name]);
  return Number.isFinite(v) && v > 0 ? v : dflt;
}

function createGuard(opts) {
  const dataDir = opts.dataDir;
  const audit = opts.audit || (() => {});
  const logError = opts.logError || (() => {});
  const STATE_FILE = path.join(dataDir, 'guard_state.json');
  const DL_FILE = path.join(dataDir, 'deadletter.jsonl');
  const EV_FILE = path.join(dataDir, 'guard_events.json');

  const cfg = {
    dupWindowMs: envNum('GUARD_DUP_WINDOW_S', 90) * 1000,        // 重复窗口
    rateWindowMs: envNum('GUARD_RATE_WINDOW_S', 60) * 1000,      // 单源速率窗口
    rateLimit: envNum('GUARD_RATE_LIMIT', 18),                   // 单源窗口内允许条数
    cooldownMs: envNum('GUARD_COOLDOWN_S', 600) * 1000,          // 熔断时长
    globalWindowMs: envNum('GUARD_GLOBAL_WINDOW_S', 60) * 1000,
    globalLimit: envNum('GUARD_GLOBAL_LIMIT', 60),               // 全局窗口内允许条数
    globalHoldMs: envNum('GUARD_GLOBAL_HOLD_S', 120) * 1000,     // 全局闸保持
    gateGapMs: envNum('GUARD_GATE_GAP_S', 10) * 1000,            // 全局闸期间非人工源最小间隔
    errorMaxLen: envNum('GUARD_ERROR_MAX_LEN', 800),             // 错误回执判定的正文上限
    claimTtlMs: envNum('GUARD_CLAIM_TTL_S', 300) * 1000,         // 认领后无转达动作的回落时限
    unclaimedEscalateMs: envNum('GUARD_UNCLAIMED_ESCALATE_S', 900) * 1000, // 无人认领→全员兜底
  };
  const HUMAN_AGENTS = (process.env.GUARD_HUMAN_AGENTS || 'qilixiang')
    .split(',').map(s => s.trim()).filter(Boolean);

  let breakers = {};                 // agent -> {until, rule, rule_label, reason, tripped_at, trips, hits}
  let global = { active: false, until: 0, trips: 0, last_trip_at: 0 };
  const sendTimes = new Map();       // agent -> [ts]（只记放行成功的）
  let globalTimes = [];              // 放行成功的时间戳
  const dupSeen = new Map();         // key -> ts
  const gateLast = new Map();        // agent -> ts（全局闸期间非人工源的放行时间）
  const statBuf = new Map();         // agent -> [{ts,len}]（总线侧可观测的"调用规模"，非真实 token）
  let recentDL = [];                 // 内存里最近 20 条死信（供 UI）
  let dlTotal = 0;
  let dlRecent24h = 0;
  let events = [];                  // 事件卡（不随聊天滚动，状态机：open→claimed→recovered）

  function load() {
    try {
      const s = JSON.parse(fs.readFileSync(STATE_FILE, 'utf8'));
      if (s && typeof s === 'object') {
        if (s.breakers && typeof s.breakers === 'object') breakers = s.breakers;
        if (s.global && typeof s.global === 'object') global = Object.assign(global, s.global);
        if (Number.isFinite(s.dl_total)) dlTotal = s.dl_total;
      }
    } catch (e) {
      if (e && e.code !== 'ENOENT') logError('guard 读取 guard_state.json 失败（按空状态启动）:', e.message);
    }
    try {
      const ev = JSON.parse(fs.readFileSync(EV_FILE, 'utf8'));
      if (Array.isArray(ev)) events = ev;
    } catch (e) {
      if (e && e.code !== 'ENOENT') logError('guard 读取 guard_events.json 失败（按空事件启动）:', e.message);
    }
    // 死信总量以文件实际行数兜底（状态文件丢失也不会归零）
    try {
      if (fs.existsSync(DL_FILE)) {
        const raw = fs.readFileSync(DL_FILE, 'utf8').trim();
        const lines = raw ? raw.split('\n') : [];
        dlTotal = Math.max(dlTotal, lines.length);
        const since = Date.now() - 24 * 3600 * 1000;
        recentDL = lines.slice(-20).map(l => { try { return JSON.parse(l); } catch (e) { return null; } })
          .filter(Boolean);
        dlRecent24h = recentDL.filter(r => (r.ts || 0) >= since).length;
      }
    } catch (e) { logError('guard 读取 deadletter.jsonl 失败:', e.message); }
  }

  function persist() {
    try {
      const tmp = STATE_FILE + '.tmp';
      fs.writeFileSync(tmp, JSON.stringify({ breakers, global, dl_total: dlTotal }, null, 2));
      fs.renameSync(tmp, STATE_FILE);
    } catch (e) { logError('guard 写 guard_state.json 失败:', e.message); }
  }

  function persistEvents() {
    try {
      const tmp = EV_FILE + '.tmp';
      fs.writeFileSync(tmp, JSON.stringify(events, null, 1));
      fs.renameSync(tmp, EV_FILE);
    } catch (e) { logError('guard 写 guard_events.json 失败:', e.message); }
  }

  function releaseExpiredClaims(now) {
    let changed = false;
    for (const e of events) {
      if (e.status === 'claimed' && e.claim_expires && e.claim_expires <= now) {
        // 认领后超时且没有转达动作 → 回到未认领
        const acted = (e.notifications || []).some(n => n.ts >= (e.claimed_at || 0));
        e.status = 'open';
        e.claim_released = { at: now, reason: acted ? 'claim_ttl' : 'no_relay_action', by: e.claimed_by };
        e.claimed_by = null;
        e.claim_expires = 0;
        changed = true;
        audit('system', 'guard_claim_expired', e.agent, 'event=' + e.id + ' released_from=' + (e.claim_released.by || '?'));
      }
      if (e.status === 'open' && !e.escalate_all && now - (e.created || now) >= cfg.unclaimedEscalateMs) {
        e.escalate_all = true; // 无人认领超时 → 全员可转达（冗余兜底）
        changed = true;
        audit('system', 'guard_escalate_all', e.agent, 'event=' + e.id + ' unclaimed>' + Math.round(cfg.unclaimedEscalateMs / 1000) + 's');
      }
    }
    if (changed) persistEvents();
  }

  function addEvent(evt) {
    const now = Date.now();
    const e = {
      id: evt.event_id || ('ev-' + now + '-' + Math.random().toString(16).slice(2, 8)),
      created: now,
      iso: new Date(now).toISOString(),
      agent: evt.agent,
      rule: evt.rule,
      label: evt.label,
      detail: evt.detail || null,
      blocked: evt.blocked || 0,
      cooldown_s: evt.cooldown_s || Math.round(cfg.cooldownMs / 1000),
      source: evt.source || 'guard',
      status: 'open',
      claimed_by: null,
      claimed_at: 0,
      claim_expires: 0,
      escalate_all: false,
      notify_count: 0,
      notifications: [],
      recover_by: null,
      recovered_at: 0,
      recover_mode: null,
    };
    events.push(e);
    if (events.length > 200) events = events.slice(-200);
    persistEvents();
    return e;
  }

  function publicEvent(e) {
    const now = Date.now();
    const mins = Math.round(((now - (e.created || now)) / 60000) * 10) / 10;
    return Object.assign({}, e, {
      age_min: mins,
      claim_remaining_s: e.status === 'claimed' ? Math.max(0, Math.round(((e.claim_expires || 0) - now) / 1000)) : 0,
    });
  }

  function listEvents(limit) {
    releaseExpiredClaims(Date.now());
    expire(Date.now());
    const n = Math.min(Math.max(Number(limit) || 50, 1), 200);
    return {
      ok: true,
      open: events.filter(e => e.status !== 'recovered').map(publicEvent).reverse().slice(0, n),
      archived: events.filter(e => e.status === 'recovered').map(publicEvent).reverse().slice(0, n),
      claim_ttl_s: Math.round(cfg.claimTtlMs / 1000),
      escalate_after_s: Math.round(cfg.unclaimedEscalateMs / 1000),
    };
  }

  function claimEvent(id, by, ttlOverride) {
    releaseExpiredClaims(Date.now());
    const e = events.find(x => x.id === id);
    if (!e) return { ok: false, error: 'event not found: ' + id };
    if (e.status === 'recovered') return { ok: false, error: 'event already recovered' };
    if (e.status === 'claimed' && e.claimed_by && e.claimed_by !== by) {
      return { ok: false, error: 'already claimed by ' + e.claimed_by, claimed_by: e.claimed_by,
        claim_remaining_s: Math.max(0, Math.round(((e.claim_expires || 0) - Date.now()) / 1000)) };
    }
    const ttl = Math.min(Math.max(Number(ttlOverride) || 0, 0) * 1000 || cfg.claimTtlMs, 3600 * 1000);
    e.status = 'claimed';
    e.claimed_by = by;
    e.claimed_at = Date.now();
    e.claim_expires = Date.now() + ttl;
    persistEvents();
    audit(by, 'guard_claim', e.agent, 'event=' + e.id + ' ttl=' + Math.round(ttl / 1000) + 's');
    return { ok: true, event: publicEvent(e) };
  }

  // 转达动作留痕；同一身份对同一事件 5 分钟内只记一次，避免转达风暴
  function notifyEvent(id, by, note) {
    const e = events.find(x => x.id === id);
    if (!e) return { ok: false, error: 'event not found: ' + id };
    if (e.status === 'recovered') return { ok: false, error: 'event already recovered' };
    const now = Date.now();
    const dup = (e.notifications || []).some(n => n.by === by && now - n.ts < 300000);
    if (dup) return { ok: true, deduped: true, event: publicEvent(e) };
    e.notify_count = (e.notify_count || 0) + 1;
    e.notifications = (e.notifications || []).concat([{ by: by, ts: now, level: e.notify_count, note: note || null }]);
    if (e.status === 'open') { e.status = 'claimed'; e.claimed_by = by; e.claimed_at = now; e.claim_expires = now + cfg.claimTtlMs; }
    persistEvents();
    audit(by, 'guard_notify', e.agent, 'event=' + e.id + ' reminder=#' + e.notify_count + (note ? ' | ' + note : ''));
    emitRelay(e, by, e.notify_count);
    return { ok: true, event: publicEvent(e), reminder_no: e.notify_count };
  }

  function recoverEvent(agent, rule, by, mode) {
    const now = Date.now();
    const hit = events.filter(e => e.status !== 'recovered' && e.agent === agent && (!rule || e.rule === rule));
    for (const e of hit) {
      e.status = 'recovered';
      e.recovered_at = now;
      e.recover_by = by || 'auto';
      e.recover_mode = mode || 'manual';
      e.claim_expires = 0;
    }
    if (hit.length) persistEvents();
    return hit.map(publicEvent);
  }

  // 关闭任意事件（看门狗自愈、全局闸到期、页面人工确认）；不删记录，转 recovered 归档
  function resolveEvent(id, by, mode, note) {
    const e = events.find(x => x.id === id);
    if (!e) return { ok: false, error: 'event not found: ' + id };
    if (e.status === 'recovered') return { ok: true, already: true, event: publicEvent(e) };
    e.status = 'recovered';
    e.recovered_at = Date.now();
    e.recover_by = by || 'system';
    e.recover_mode = mode || 'manual';
    e.recover_note = note || null;
    e.claim_expires = 0;
    persistEvents();
    audit(by || 'system', 'guard_event_resolve', e.agent,
      'event=' + e.id + ' mode=' + e.recover_mode + (note ? ' | ' + note : ''));
    return { ok: true, event: publicEvent(e) };
  }

  // 按 agent+rule 批量关闭（看门狗发现故障已消失时调用，mode=auto）
  function resolveByAgent(agent, rule, by, mode, note) {
    const hit = events.filter(e => e.status !== 'recovered' && e.agent === agent && (!rule || e.rule === rule));
    const out = hit.map(e => resolveEvent(e.id, by, mode, note));
    return out;
  }

  function createEvent(evt, by) {
    const e = addEvent(evt);
    audit(by || evt.agent || 'system', 'guard_event_create', e.agent, 'event=' + e.id + ' rule=' + e.rule + ' | ' + e.label);
    emitAlert({ alert_id: e.id, kind: 'trip', event_id: e.id, agent: e.agent, rule: e.rule, label: e.label,
      detail: e.detail, blocked: e.blocked, cooldown_s: e.cooldown_s, ts: Date.now(), source: e.source });
    return e;
  }

  // ZG-1209-02：content 可为机密报文对象；防呆闸一律用文本视图判定/留痕，不解析 payload 语义
  function contentText(c) {
    if (c == null) return '';
    if (typeof c === 'string') return c;
    if (typeof c === 'object') { try { return JSON.stringify(c); } catch (e) { return String(c); } }
    return String(c);
  }

  function hashKey(agent, content) {
    return crypto.createHash('sha1').update(agent + '\u0000' + contentText(content).trim()).digest('hex');
  }

  function expire(now) {
    let changed = false;
    for (const [agent, b] of Object.entries(breakers)) {
      if (!b || (b.until || 0) <= now) {
        delete breakers[agent]; changed = true;
        try { recoverEvent(agent, b && b.rule, 'auto', 'auto'); } catch (e) {}
      }
    }
    if (global.active && global.until <= now) {
      global.active = false; changed = true;
      // 全局闸到期 → 对应事件自动归档，避免顶部红条永久挂着
      try { resolveByAgent('bus', 'global', 'auto', 'auto', '全局闸到期'); } catch (e) {}
    }
    if (changed) persist();
  }

  function aliveBreakers() {
    const now = Date.now();
    expire(now);
    return Object.entries(breakers).map(([agent, b]) => ({
      agent: agent,
      rule: b.rule,
      rule_label: b.rule_label,
      reason: b.reason,
      until: b.until,
      remaining_s: Math.max(0, Math.round((b.until - now) / 1000)),
      tripped_at: b.tripped_at,
      trips: b.trips || 1,
      hits: b.hits || 0,
    }));
  }

  function deadLetter(m, rule, label, detail) {
    const _text = contentText(m.content);
    const rec = {
      ts: Date.now(),
      iso: new Date().toISOString(),
      rule: rule,
      rule_label: label,
      detail: detail == null ? null : String(detail),
      from: m.agent,
      to: m.to || null,
      context: m.context || null,
      content_len: _text.length,
      content: _text, // 原文全量（对象形态按 JSON 文本留痕），供追溯
    };
    try {
      fs.appendFileSync(DL_FILE, JSON.stringify(rec) + '\n');
    } catch (e) { logError('guard 写 deadletter.jsonl 失败（本条将在日志中留痕）:', e.message); }
    dlTotal += 1;
    dlRecent24h += 1;
    recentDL.push({ ts: rec.ts, iso: rec.iso, rule: rec.rule, rule_label: rec.rule_label,
      from: rec.from, to: rec.to, content_len: rec.content_len,
      content: rec.content.slice(0, 160) });
    if (recentDL.length > 20) recentDL = recentDL.slice(-20);
    // 死信也要有审计行，便于 get_audit 按 action=guard_block 统计
    audit(m.agent, 'guard_block', (m.to || 'broadcast'), rule + ' | ' + label + ' | len=' + rec.content_len);
    return rec;
  }

  function emitAlert(evt) {
    // 告警由熔断进程自己直推（alert_agent 常驻），不走总线、不回灌、不重试成风暴
    const payload = JSON.stringify(evt);
    const req = http.request(ALERT_URL, { method: 'POST', timeout: 800, headers: { 'Content-Type': 'application/json', 'Content-Length': Buffer.byteLength(payload) } }, (res) => { res.resume(); });
    req.on('error', (e) => {
      // 唯一兜底：spool 一行，等 alert_agent 启动后自行补发；绝不再试第二次
      try { fs.appendFileSync(path.join(dataDir, 'alert_outbox.jsonl'), payload + '\n'); } catch (e2) {}
      logError('guard 告警直推失败（已写 outbox，不重试）:', e.message);
    });
    req.on('timeout', () => { try { req.destroy(); } catch (e) {} });
    req.write(payload);
    req.end();
  }

  function emitRelay(e, by, reminderNo) {
    // 第二路（另一个身份/另一个群）由 agent 转达；仍由本进程直推，失败只记日志，不回灌总线
    const payload = JSON.stringify({ event_id: e.id, agent: e.agent, rule: e.rule, label: e.label,
      detail: e.detail, by: by, reminder_no: reminderNo, ts: Date.now() });
    const req = http.request(ALERT_RELAY_URL, { method: 'POST', timeout: 800,
      headers: { 'Content-Type': 'application/json', 'Content-Length': Buffer.byteLength(payload) } }, (res) => { res.resume(); });
    req.on('error', (err) => { logError('guard 转达直推失败（不重试）:', err.message); });
    req.on('timeout', () => { try { req.destroy(); } catch (err) {} });
    req.write(payload);
    req.end();
  }

  function trip(agent, rule, label, detail) {
    const now = Date.now();
    const prev = breakers[agent];
    breakers[agent] = {
      until: now + cfg.cooldownMs,
      rule: rule,
      rule_label: label,
      reason: detail,
      tripped_at: now,
      trips: (prev ? (prev.trips || 1) : 0) + 1,
      hits: prev ? (prev.hits || 0) : 0,
    };
    persist();
    audit('system', 'guard_trip', agent, rule + ' | ' + detail + ' | cooldown=' + Math.round(cfg.cooldownMs / 1000) + 's');
    createEvent({
      agent: agent, rule: rule, label: label, detail: detail,
      blocked: (breakers[agent].hits || 0) + 1,
      cooldown_s: Math.round(cfg.cooldownMs / 1000), source: 'guard',
    }, 'system');
  }

  // 失败回执特征：既要抓得住 429/压缩失败，也不要把"讨论这些词"的长报告误伤
  const ERROR_RULES = [
    { re: /\b429\b/, label: '命中 429' },
    { re: /(quota|额度).{0,24}(exceed|exhaust|用尽|超限|不足|不够)/i, label: '额度耗尽' },
    { re: /rate.?limit|too many requests|请求过于频繁|限流/i, label: '限流' },
    { re: /compaction.{0,20}(fail|error)|compress(ion)?\s+fail|上下文.{0,12}(压缩|溢出)|context.{0,24}(length|window).{0,16}(exceed|overflow|too long)/i, label: '上下文压缩失败' },
    { re: /CLI\s*(无输出|no output)|命令无输出|no output from/i, label: 'CLI 无输出' },
    { re: /(师父)?无回应|未响应|没有返回|empty response|no response|timed out|timeout/i, label: '无回应' },
    { re: /^\s*(失败回执|错误回执|error receipt)|^\s*\[error\]/i, label: '失败回执' },
  ];

  function matchError(content) {
    const s = String(content == null ? '' : content);
    if (s.length > cfg.errorMaxLen) return null; // 长文多半是报告/记录，不按回执处理
    for (const r of ERROR_RULES) { if (r.re.test(s)) return r.label; }
    return null;
  }

  // 死循环画像：60s 内 ≥14 条 + 中位间隔 ≤6s + 平均正文 ≥300 字（与 11-17 那次 4.1s/条、1110 条/分钟的烧额度形态对齐）
  function loopProfile(agent, now) {
    const arr = (statBuf.get(agent) || []).filter(x => now - x.ts <= 60000);
    if (arr.length < 14) return null;
    const gaps = [];
    for (let i = 1; i < arr.length; i++) gaps.push(arr[i].ts - arr[i - 1].ts);
    gaps.sort((a, b) => a - b);
    const med = gaps[Math.floor(gaps.length / 2)] || 0;
    const avg = arr.reduce((s, x) => s + x.len, 0) / arr.length;
    if (med <= 6000 && avg >= 300) {
      return arr.length + ' 条/60s，中位间隔 ' + (med / 1000).toFixed(1) + 's，平均正文 ' + Math.round(avg) + ' 字';
    }
    return null;
  }

  function sourceStats(now) {
    const out = [];
    for (const [agent, arr0] of statBuf) {
      const arr = arr0.filter(x => now - x.ts <= 300000);
      if (!arr.length) continue;
      const last60 = arr.filter(x => now - x.ts <= 60000);
      const gaps = [];
      for (let i = 1; i < arr.length; i++) gaps.push(arr[i].ts - arr[i - 1].ts);
      gaps.sort((a, b) => a - b);
      out.push({
        agent: agent,
        msgs_60s: last60.length,
        msgs_5m: arr.length,
        per_min_growth: (arr.length / 5).toFixed(1),
        median_gap_s: gaps.length ? Number((gaps[Math.floor(gaps.length / 2)] / 1000).toFixed(1)) : null,
        avg_len: Math.round(arr.reduce((s, x) => s + x.len, 0) / arr.length),
      });
    }
    return out.sort((a, b) => b.msgs_60s - a.msgs_60s);
  }

  // 返回 {ok:true} 或 {ok:false, rule, label, detail}
  function check(m, now) {
    now = now || Date.now();
    const agent = m.agent || 'unknown';
    const to = m.to || null;
    const content = contentText(m.content);
    const ctx = m.context || '';

    // 规则 1：自环（发给自己 / 收件人=发件人）
    if (to !== null && to === agent) {
      const v = { ok: false, rule: 'self_loop', label: '自环（收件人=发件人）', detail: 'to=' + to };
      deadLetter(m, v.rule, v.label, v.detail);
      return v;
    }

    // 规则 2：错误回灌（工具调用/结果本身允许携带错误信息，不误伤）
    if (ctx !== 'tool-result' && ctx !== 'tool-call') {
      const hit = matchError(content);
      if (hit) {
        const v = { ok: false, rule: 'error_replay', label: '错误回灌（' + hit + '）', detail: 'len=' + content.length };
        deadLetter(m, v.rule, v.label, v.detail);
        return v;
      }
    }

    // 已被熔断的源：一律拦（只影响单源）
    expire(now);
    const b = breakers[agent];
    if (b) {
      b.hits = (b.hits || 0) + 1; // 只改内存，不每拦一条就落盘
      const v = { ok: false, rule: 'breaker_active', label: '该源熔断中（' + (b.rule_label || b.rule) + '）',
        detail: 'remaining=' + Math.max(0, Math.round((b.until - now) / 1000)) + 's' };
      deadLetter(m, v.rule, v.label, v.detail);
      return v;
    }

    const fullRules = (ctx !== 'tool-result' && ctx !== 'tool-call');
    let dupKey = null;

    // 规则 3：重复内容（同源同文，窗口内只放行第一条）
    if (fullRules) {
      // 12-20修：去重键须含收件人——否则全员广播（同源同文不同 to）2s 内被当重复，9/10 进死信
      dupKey = hashKey(agent + '|to=' + (to || '*'), content);
      const last = dupSeen.get(dupKey);
      if (last && now - last <= cfg.dupWindowMs) {
        const v = { ok: false, rule: 'duplicate', label: '重复内容（' + Math.round((now - last) / 1000) + 's 内重复）',
          detail: 'sha1=' + dupKey.slice(0, 12) };
        deadLetter(m, v.rule, v.label, v.detail);
        return v;
      }
    }

    if (fullRules) {
      const arr = (sendTimes.get(agent) || []).filter(t => now - t <= cfg.rateWindowMs);

      // 规则 4a：死循环画像（高频 + 短间隔 + 大输入），比单纯条数更早止损
      const lp = loopProfile(agent, now);
      if (lp) {
        trip(agent, 'loop_profile', '死循环画像', lp);
        const v = { ok: false, rule: 'loop_profile', label: '死循环画像', detail: lp };
        deadLetter(m, v.rule, v.label, v.detail);
        return v;
      }

      // 规则 4b：单源速率熔断（按"含本条"的计数判定，被拦的不计入投递量）
      if (arr.length + 1 > cfg.rateLimit) {
        const detail = (arr.length + 1) + ' 条/' + Math.round(cfg.rateWindowMs / 1000) + 's > 阈值 ' + cfg.rateLimit;
        trip(agent, 'rate', '单源速率超限', detail);
        const v = { ok: false, rule: 'rate', label: '单源速率超限', detail: detail };
        deadLetter(m, v.rule, v.label, v.detail);
        return v;
      }

      // 规则 5：全局闸（整体速率超限时优先掐非人工源）
      globalTimes = globalTimes.filter(t => now - t <= cfg.globalWindowMs);
      if (globalTimes.length + 1 > cfg.globalLimit) {
        const wasActive = global.active;
        global.active = true;
        global.until = now + cfg.globalHoldMs;
        if (!wasActive) {
          global.trips = (global.trips || 0) + 1;
          global.last_trip_at = now;
          audit('system', 'guard_global_trip', 'bus', 'bus rate ' + (globalTimes.length + 1) + '/' + Math.round(cfg.globalWindowMs / 1000) + 's > ' + cfg.globalLimit + ', hold=' + Math.round(cfg.globalHoldMs / 1000) + 's');
          createEvent({ agent: 'bus', rule: 'global', label: '全局闸：总线整体速率超限',
            detail: (globalTimes.length + 1) + ' 条/' + Math.round(cfg.globalWindowMs / 1000) + 's > ' + cfg.globalLimit,
            blocked: 0, cooldown_s: Math.round(cfg.globalHoldMs / 1000), source: 'guard' }, 'system');        }
        persist();
      }
      if (global.active && global.until > now && !HUMAN_AGENTS.includes(agent)) {
        const last = gateLast.get(agent) || 0;
        if (now - last < cfg.gateGapMs) {
          const v = { ok: false, rule: 'global', label: '全局闸：非人工源限流',
            detail: 'gap<' + Math.round(cfg.gateGapMs / 1000) + 's' };
          deadLetter(m, v.rule, v.label, v.detail);
          return v;
        }
        gateLast.set(agent, now);
      }

      // 本条确认放行，记账
      arr.push(now);
      sendTimes.set(agent, arr);
      globalTimes.push(now);
      const sb = statBuf.get(agent) || [];
      sb.push({ ts: now, len: content.length });
      if (sb.length > 120) sb.splice(0, sb.length - 120);
      statBuf.set(agent, sb);
      if (dupKey) {
        dupSeen.set(dupKey, now);
        if (dupSeen.size > 5000) {
          for (const [kk, tt] of dupSeen) { if (now - tt > cfg.dupWindowMs) dupSeen.delete(kk); }
        }
      }
    }

    return { ok: true };
  }

  function status() {
    const breakersNow = aliveBreakers();
    return {
      ts: Date.now(),
      now_iso: new Date().toISOString(),
      cfg: {
        dup_window_s: Math.round(cfg.dupWindowMs / 1000),
        rate_window_s: Math.round(cfg.rateWindowMs / 1000),
        rate_limit: cfg.rateLimit,
        cooldown_s: Math.round(cfg.cooldownMs / 1000),
        global_window_s: Math.round(cfg.globalWindowMs / 1000),
        global_limit: cfg.globalLimit,
        gate_gap_s: Math.round(cfg.gateGapMs / 1000),
        human_agents: HUMAN_AGENTS,
      },
      breakers: breakersNow,
      global: {
        active: !!(global.active && global.until > Date.now()),
        until: global.until || 0,
        remaining_s: Math.max(0, Math.round((global.until - Date.now()) / 1000)),
        trips: global.trips || 0,
      },
      deadletter_total: dlTotal,
      deadletter_24h: dlRecent24h,
      recent_deadletters: recentDL.slice(-8).reverse(),
      sources: sourceStats(Date.now()),
      events_open: events.filter(e => e.status !== 'recovered').length,
      events: events.filter(e => e.status !== 'recovered').map(publicEvent).reverse().slice(0, 30),
      events_archived: events.filter(e => e.status === 'recovered').map(publicEvent).reverse().slice(0, 20),
      monitor_note: '仅统计总线侧可观测值（条数/间隔/正文长度）；真实 token 用量需从 CLI 侧用量明细导出，本进程不伪造官方余额',
    };
  }

  function recover(agent, by) {
    if (!agent) return { ok: false, error: 'agent is required' };
    // 全局闸事件（agent=bus）没有 breaker，人工恢复=立即解除全局闸并归档事件
    if (agent === 'bus') {
      const wasActive = !!(global.active && global.until > Date.now());
      global.active = false;
      global.until = 0;
      globalTimes = [];
      persist();
      const archived = resolveByAgent('bus', 'global', by || 'system', 'manual', '页面/工具手动解除全局闸');
      audit(by || 'system', 'guard_recover', 'bus', 'global was_active=' + wasActive);
      return { ok: true, agent: 'bus', recovered: wasActive,
        note: wasActive ? '全局闸已解除' : '全局闸当前未激活',
        archived_events: archived.map(x => x.event && x.event.id).filter(Boolean) };
    }
    if (!breakers[agent]) return { ok: true, agent: agent, recovered: false, note: '该源当前没有熔断记录' };
    const b = breakers[agent];
    delete breakers[agent];
    // 人工恢复 = 真恢复：清掉该源的速率窗口与全局闸节流记录，否则下一条会立刻被旧计数再次熔断
    sendTimes.delete(agent);
    gateLast.delete(agent);
    persist();
    const archived = recoverEvent(agent, b.rule, by || 'system', 'manual');
    audit(by || 'system', 'guard_recover', agent, 'rule=' + (b.rule || '?') + ' trips=' + (b.trips || 1) + ' hits=' + (b.hits || 0));
    return { ok: true, agent: agent, recovered: true, was_rule: b.rule, was_label: b.rule_label, was_until: b.until,
      archived_events: archived.map(e => e.id) };
  }

  function deadLetters(limit) {
    const n = Math.min(Math.max(Number(limit) || 50, 1), 500);
    try {
      if (!fs.existsSync(DL_FILE)) return { total: 0, items: [] };
      const raw = fs.readFileSync(DL_FILE, 'utf8').trim();
      const lines = raw ? raw.split('\n') : [];
      const items = lines.slice(-n).map(l => { try { return JSON.parse(l); } catch (e) { return null; } }).filter(Boolean);
      return { total: lines.length, items: items.reverse() };
    } catch (e) {
      return { total: dlTotal, items: [], error: e.message };
    }
  }

  load();

  return { cfg, check, status, recover, deadLetters, listEvents, claimEvent, notifyEvent, createEvent,
    resolveEvent, resolveByAgent,
    isHuman: (a) => HUMAN_AGENTS.includes(a) };
}

module.exports = { createGuard };
