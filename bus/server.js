// agent-bridge v0.4 —— 本地 Agent 消息总线（加固版 + 平台厚化层）
// 变更对照 v0.3（2026-11-10「总线做厚」三件套，旧7工具行为零改动）：
//   v0.4-1 架构卡（architectures.json）：每个 agent 一张技术规格卡（人格/模型/记忆/技能/工具/工作流/部署/评测/接入面），
//          入职=填卡而非开发；director(ADMIN) 可代填，其他 agent 只能写自己的卡
//   v0.4-2 工具注册表（state.tools）：agent 声明自己可对外提供的服务工具；call_tool=异步两跳协议
//          （总线投递 [TOOL_CALL|id] 给 owner → owner 执行后 tool_result 回填 → 总线把 [TOOL_RESULT|id] 转回调用方）
//   v0.4-3 统一审计（audit.jsonl append-only）：identify/send/read/mark/工具注册调用/架构卡变更全留痕，
//          heartbeat 不记（25s一次会爆），启动时 >20000 行滚动到 audit.jsonl.1
//   v0.4-4 新增8个MCP工具：set_architecture/get_architecture/list_architectures/
//          register_tool/list_tools/call_tool/tool_result/get_audit
// 变更对照 v0.2（依据《复核报告_本地Agent总线_20261015.md》逐条修复）：
//   P0-1 所有 JSON.parse 包 try/catch，坏 JSON 返回 400；全局 uncaughtException/unhandledRejection 兜底记日志不退出
//   P0-2 统一鉴权：/、/mcp(POST+GET+DELETE)、/messages(GET+POST)、/identify 全部走同一鉴权，无 token 一律 401
//   P0-3 每 agent 独立凭证：DATA_DIR/agents.json（name→token），服务端凭 token 认定身份，禁止自报名字获信
//   P0-4 Origin 白名单校验，非白名单 403；CORS 按通过校验的 Origin 回显，不再 *
//   P0-5 SSE 按身份过滤：点对点私信只推收发双方连接，广播才推全员
//   P0-6 端口占用区分：占用者是本总线另一实例 → exit 0；是别的程序 → 明确报错 exit 2
//   P1-7 MCP 会话：initialize 建 Mcp-Session-Id 并存储，后续请求必须带有效 session（缺失 400 / 伪造 404），DELETE 终止会话
//   P1-8 在线状态：identify/心跳刷新 lastSeen，90s(可配) 无心跳离线；list_agents 只返回在线；list_all_registered 返回全部
//   P1-9 消息保留：默认最近 1000 条 / 7 天（可配），内存与落盘同步裁剪
//   P1-10 请求体上限默认 1MB（可配），超限 413
//   P2-11 原子写盘（临时文件+rename）；data.json 损坏显式报错并备份坏文件，不静默吞错
//   P2-14 一次性迁移：删顶层 contexts 残留、旧 read 字段并入 read_by；GET / 的 port 输出数字
//   ZG-1201-01：持久化单调 seq；可选 op_key 发送幂等；定向私信 base_seq 旧上下文答复拦截
//   ZG-1209-02：Agent 机密报文（raw_json）通道——content 允许 {format,payload,summary} 对象；
//               纯文本行为不变；透传不解析 payload；缺 summary/超长 400；GET ?raw=only 只拉机密报文
//   ZG-1220-07：send_message 幂等（120s 内同 from|to|content 前512字返回原 id+deduped）；
//               同收件人任务型消息串行（queued/delivered/acked，回执 ack 并 FIFO 放行）
const http = require('http');
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');

const VERSION = '0.4';
const PROTOCOL_VERSION = '2025-03-26';
const PORT = Number(process.env.PORT || 3721);
const HOST = process.env.HOST || '127.0.0.1';
const DATA_DIR = process.env.DATA_DIR || path.join(__dirname, 'data');
const STATE_FILE = path.join(DATA_DIR, 'data.json');
const AGENTS_FILE = path.join(DATA_DIR, 'agents.json');
const ARCH_FILE = path.join(DATA_DIR, 'architectures.json');
const AUDIT_FILE = path.join(DATA_DIR, 'audit.jsonl');
const ERROR_LOG = path.join(DATA_DIR, 'bus-error.log');
const DEADLETTER_FILE = path.join(DATA_DIR, 'deadletter.jsonl');
const ADMIN_AGENTS = (process.env.ADMIN_AGENTS || 'director').split(',').map(s => s.trim()).filter(Boolean); // v0.4-1 可代填架构卡的身份
const MAX_TOOL_CALLS = Number(process.env.MAX_TOOL_CALLS || 500);           // v0.4-2 工具调用流水保留条数
const AUDIT_ROTATE_LINES = Number(process.env.AUDIT_ROTATE_LINES || 20000); // v0.4-3 审计滚动阈值
const MAX_BODY_BYTES = Number(process.env.MAX_BODY_BYTES || 1024 * 1024);   // P1-10 默认 1MB
const MAX_MESSAGES = Number(process.env.MAX_MESSAGES || 1000);              // P1-9 默认保留最近 1000 条
const MSG_TTL_MS = Number(process.env.MSG_TTL_DAYS || 7) * 24 * 3600 * 1000; // P1-9 默认 7 天
// ZG-1220-07：send_message 幂等窗口（默认 120s；env BUS_DEDUPE_TTL_MS 可调，0 等于关闭）
const DEDUPE_TTL_MS = (() => {
  const raw = process.env.BUS_DEDUPE_TTL_MS;
  if (raw === undefined || raw === null || String(raw).trim() === '') return 120000;
  const n = Number(raw);
  return Number.isFinite(n) && n >= 0 ? n : 120000;
})();
// 2026-11-17 自机制补洞（ZG-1117-07）：死信 90 天/5000 行双限，错误日志 10MB 滚动
const DEADLETTER_TTL_MS = Number(process.env.DEADLETTER_TTL_DAYS || 90) * 24 * 3600 * 1000;
const DEADLETTER_MAX_LINES = Number(process.env.DEADLETTER_MAX_LINES || 5000);
const ERROR_LOG_MAX_BYTES = Number(process.env.ERROR_LOG_MAX_BYTES || 10 * 1024 * 1024);
const MAINT_INTERVAL_MS = Number(process.env.MAINT_INTERVAL_MS || 60000);  // 维护节拍，测试可缩短
const ONLINE_TIMEOUT_MS = Number(process.env.ONLINE_TIMEOUT_MS || 90000);    // P1-8 默认 90s 无心跳离线
const SESSION_TTL_MS = Number(process.env.SESSION_TTL_MS || 3600000);        // P1-7 session 默认 1 小时
// P0-4 Origin 白名单：默认放行 localhost/127.0.0.1 任意端口；ALLOWED_ORIGINS 可逗号分隔追加精确 Origin
const ORIGIN_WHITELIST_RE = /^https?:\/\/(localhost|127\.0\.0\.1)(:\d+)?$/;
const EXTRA_ORIGINS = (process.env.ALLOWED_ORIGINS || '').split(',').map(s => s.trim()).filter(Boolean);

fs.mkdirSync(DATA_DIR, { recursive: true });

function logError(...args) {
  try { rotateErrorLog(); } catch (e) {}
  const line = '[' + new Date().toISOString() + '] ' + args.map(a => (a && a.stack) ? a.stack : String(a)).join(' ');
  try { console.error(line); } catch (e) {}
  try { fs.appendFileSync(ERROR_LOG, line + '\n'); } catch (e) {}
}

// ---------- P0-1 全局兜底：记日志不退出 ----------
process.on('uncaughtException', (e) => { logError('uncaughtException:', e); });
process.on('unhandledRejection', (e) => { logError('unhandledRejection:', e); });

// ---------- P0-3 每 agent 独立凭证（name → token），启动必须有 ----------
let agentTokens = {};
try {
  agentTokens = JSON.parse(fs.readFileSync(AGENTS_FILE, 'utf8'));
} catch (e) {
  console.error('[agent-bridge] FATAL: 无法读取 ' + AGENTS_FILE + '（每 agent 独立凭证配置）。请先按 agents.json 模板生成。错误: ' + e.message);
  process.exit(1);
}
const tokenToAgent = new Map();
for (const [name, tok] of Object.entries(agentTokens)) {
  if (typeof tok === 'string' && tok) tokenToAgent.set(tok, name);
}
if (tokenToAgent.size === 0) {
  console.error('[agent-bridge] FATAL: ' + AGENTS_FILE + ' 中没有任何有效 name→token 条目。');
  process.exit(1);
}

// ---------- 状态加载 + P2-14 一次性迁移 + P2-11 损坏显式处理 ----------
let state = { agents: {}, messages: [] };
if (fs.existsSync(STATE_FILE)) {
  const raw = fs.readFileSync(STATE_FILE, 'utf8');
  try {
    state = JSON.parse(raw);
  } catch (e) {
    // P2-11 不许吞错后从空状态静默重来：显式报错 + 备份坏文件
    const badCopy = STATE_FILE + '.corrupt-' + Date.now();
    try { fs.renameSync(STATE_FILE, badCopy); } catch (e2) {}
    logError('FATAL-ish: data.json 解析失败，已备份坏文件到 ' + badCopy + '，从空状态启动。错误:', e);
    state = { agents: {}, messages: [] };
  }
}
if (!state || typeof state !== 'object') state = { agents: {}, messages: [] };
if (!state.agents || typeof state.agents !== 'object') state.agents = {};
if (!Array.isArray(state.messages)) state.messages = [];
// v0.4-2 state.tools（工具注册表）与 state.tool_calls（调用流水）迁移初始化（向后兼容旧 data.json）
if (!state.tools || typeof state.tools !== 'object') state.tools = {};
if (!Array.isArray(state.tool_calls)) state.tool_calls = [];

// ---------- v0.4-1 架构卡：architectures.json（agent_id → {updated, by, arch}） ----------
let architectures = {};
try {
  if (fs.existsSync(ARCH_FILE)) architectures = JSON.parse(fs.readFileSync(ARCH_FILE, 'utf8'));
} catch (e) {
  const badCopy = ARCH_FILE + '.corrupt-' + Date.now();
  try { fs.renameSync(ARCH_FILE, badCopy); } catch (e2) {}
  logError('FATAL-ish: architectures.json 解析失败，已备份坏文件到 ' + badCopy + '，从空架构卡启动。错误:', e);
  architectures = {};
}
if (!architectures || typeof architectures !== 'object') architectures = {};
function saveArchitectures() {
  try {
    const tmp = ARCH_FILE + '.tmp';
    fs.writeFileSync(tmp, JSON.stringify(architectures, null, 2));
    fs.renameSync(tmp, ARCH_FILE);
  } catch (e) { logError('saveArchitectures() 写盘失败:', e); }
}

// ---------- v0.4-3 统一审计：audit.jsonl append-only ----------
function audit(agent, action, target, detail) {
  try {
    const line = JSON.stringify({ ts: Date.now(), iso: new Date().toISOString(), agent: agent || 'unknown', action: action, target: target == null ? null : String(target), detail: detail == null ? null : String(detail).slice(0, 300) });
    fs.appendFileSync(AUDIT_FILE, line + '\n');
  } catch (e) { logError('audit() 写盘失败:', e); }
}
function rotateAudit() {
  try {
    if (!fs.existsSync(AUDIT_FILE)) return;
    let lines = 0, buf = Buffer.alloc(0);
    const fd = fs.openSync(AUDIT_FILE, 'r');
    const size = fs.fstatSync(fd).size;
    const CHUNK = 65536;
    while (true) { // 从尾部反向数行数，不为读全文件买单
      const len = Math.min(CHUNK, Math.max(0, size - buf.length));
      if (len === 0) break;
      const b = Buffer.alloc(len);
      fs.readSync(fd, b, 0, len, size - buf.length - len);
      buf = Buffer.concat([b, buf]);
      lines = buf.toString('utf8').split('\n').length - 1;
      if (lines > AUDIT_ROTATE_LINES) break;
    }
    fs.closeSync(fd);
    if (lines > AUDIT_ROTATE_LINES) {
      fs.renameSync(AUDIT_FILE, AUDIT_FILE + '.1');
      audit('system', 'audit_rotate', AUDIT_FILE + '.1', lines + ' lines rolled');
    }
  } catch (e) { logError('rotateAudit() 失败:', e); }
}
rotateAudit();
// P2-14 迁移：删顶层 contexts 残留；旧 read 字段并入 read_by 后删除
if ('contexts' in state) { delete state.contexts; }
let lastSeq = 0;
state.messages = state.messages.map(m => {
  if (!m || typeof m !== 'object') return null;
  if (!Array.isArray(m.read_by)) {
    m.read_by = Array.isArray(m.read) ? m.read.slice() : [];
  }
  if ('read' in m) delete m.read;
  // ZG-1201-01：老消息按原数组顺序补号；保留已合法且递增的 seq，不重排消息。
  if (Number.isSafeInteger(m.seq) && m.seq > lastSeq) {
    lastSeq = m.seq;
  } else {
    lastSeq += 1;
    m.seq = lastSeq;
  }
  return m;
}).filter(Boolean);
// 下一序号单独持久化：即使最新消息被保留策略裁掉，重启后也不回退、不复用。
if (!Number.isSafeInteger(state.next_seq) || state.next_seq <= lastSeq) state.next_seq = lastSeq + 1;

// ---------- P2-11 原子写盘：临时文件 + rename ----------
function save() {
  try {
    const tmp = STATE_FILE + '.tmp';
    fs.writeFileSync(tmp, JSON.stringify(state, null, 2));
    fs.renameSync(tmp, STATE_FILE);
  } catch (e) { logError('save() 写盘失败:', e); }
}
save(); // 启动迁移落盘：seq/next_seq 必须在接收新消息前可恢复

// ---------- P1-9 消息保留裁剪（内存与落盘同步） ----------
function pruneMessages() {
  const now = Date.now();
  const before = state.messages.length;
  state.messages = state.messages.filter(m => now - (m.ts || 0) <= MSG_TTL_MS);
  if (state.messages.length > MAX_MESSAGES) state.messages = state.messages.slice(-MAX_MESSAGES);
  if (state.messages.length !== before) save();
}

// ---------- ZG-1117-07：deadletter.jsonl 保留策略（90 天 + 5000 行双限） ----------
// 只按整行裁剪：先整体备份成 .1，再原子写回；写失败把 .1 还原，绝不丢原文、不截半行。
function pruneDeadletters() {
  try {
    if (!fs.existsSync(DEADLETTER_FILE)) return;
    const raw = fs.readFileSync(DEADLETTER_FILE, 'utf8');
    if (!raw) return;
    const all = raw.split('\n').filter(l => l.length > 0);
    const now = Date.now();
    let kept = all.filter(line => {
      try {
        const rec = JSON.parse(line);
        if (!rec || typeof rec.ts !== 'number') return true; // 结构异常也保留，避免静默丢原文
        return now - rec.ts <= DEADLETTER_TTL_MS;
      } catch (e) { return true; }
    });
    if (kept.length > DEADLETTER_MAX_LINES) kept = kept.slice(-DEADLETTER_MAX_LINES);
    if (kept.length === all.length) return; // 未超限，不动文件
    const rolled = DEADLETTER_FILE + '.1';
    if (fs.existsSync(rolled)) fs.unlinkSync(rolled);
    fs.renameSync(DEADLETTER_FILE, rolled);
    try {
      // rename 与写回之间若 guard 又追加了死信，先并回来再写，避免覆盖新数据
      try {
        const extra = fs.readFileSync(DEADLETTER_FILE, 'utf8');
        if (extra.trim()) {
          kept = kept.concat(extra.split('\n').filter(l => l.length > 0));
          if (kept.length > DEADLETTER_MAX_LINES) kept = kept.slice(-DEADLETTER_MAX_LINES);
        }
      } catch (e) { /* 文件不存在 = 无并发追加，正常 */ }
      const tmp = DEADLETTER_FILE + '.tmp';
      fs.writeFileSync(tmp, kept.length ? kept.join('\n') + '\n' : '');
      fs.renameSync(tmp, DEADLETTER_FILE);
      audit('system', 'deadletter_trim', DEADLETTER_FILE, 'kept ' + kept.length + '/' + all.length + ' lines, backup ' + rolled);
    } catch (e) {
      try { if (!fs.existsSync(DEADLETTER_FILE)) fs.copyFileSync(rolled, DEADLETTER_FILE); } catch (e2) {}
      throw e;
    }
  } catch (e) { logError('pruneDeadletters() 失败:', e); }
}

// ---------- ZG-1117-07：bus-error.log 超限滚 .1（只留 1 代） ----------
function rotateErrorLog() {
  try {
    if (!fs.existsSync(ERROR_LOG)) return;
    if (fs.statSync(ERROR_LOG).size <= ERROR_LOG_MAX_BYTES) return;
    const rolled = ERROR_LOG + '.1';
    try { if (fs.existsSync(rolled)) fs.unlinkSync(rolled); } catch (e) {}
    fs.renameSync(ERROR_LOG, rolled);
  } catch (e) {
    try { console.error('[agent-bridge] rotateErrorLog() 失败: ' + e.message); } catch (e2) {}
  }
}

function maintenanceTick() {
  pruneMessages();
  pruneDeadletters();
  rotateErrorLog();
}
maintenanceTick();
setInterval(maintenanceTick, MAINT_INTERVAL_MS).unref();

// ---------- 2026-11-17 防呆与自主止血（guard.js）：所有投递的唯一闸门 ----------
const { createGuard } = require('./guard');
const guard = createGuard({ dataDir: DATA_DIR, audit: audit, logError: logError });

// ---------- P1-8 在线状态 ----------
function isOnline(name) {
  const a = state.agents[name];
  return !!(a && (Date.now() - (a.lastSeen || 0)) <= ONLINE_TIMEOUT_MS);
}
function touchAgent(name, context) {
  const prev = state.agents[name] || {};
  state.agents[name] = { id: name, name: name, context: (context !== undefined ? context : (prev.context || null)), lastSeen: Date.now() };
  save();
}

// ---------- P1-7 MCP 会话存储 ----------
const sessions = new Map(); // sid -> { agent, createdAt, lastSeen }
setInterval(() => {
  const now = Date.now();
  for (const [sid, s] of sessions) { if (now - s.lastSeen > SESSION_TTL_MS) sessions.delete(sid); }
}, 60000).unref();

// ---------- 工具清单（v0.3：身份一律由 token 认定，from/agent 参数不再被信任） ----------
const TOOLS = [
  { name: 'identify', description: '注册/更新本 agent 的身份与上下文（name 必须与凭证身份一致，可省略）', inputSchema: { type: 'object', properties: { name: { type: 'string', description: '本 agent 名（可省略，由凭证认定）' }, context: { type: 'string', description: '备注' } } } },
  { name: 'send_message', description: '给某个 agent 发消息；to 留空/null 表示广播。发送方由凭证认定。content 可为纯文本，或 ZG-1209-02 机密报文对象 {format:"raw_json",payload:{...},summary:"≤50字人话摘要"}。op_key 可在消息保留窗口内幂等重试；定向私信可带 base_seq 拦截旧上下文答复', inputSchema: { type: 'object', properties: { to: { type: 'string', description: '接收方 agent 名，留空表示广播' }, content: { anyOf: [{ type: 'string' }, { type: 'object' }], description: '消息正文；纯文本或机密报文对象（format/payload/summary 三键）' }, context: { type: 'string', description: '可选上下文标签' }, op_key: { type: 'string', minLength: 1, maxLength: 128, description: '可选：同一发送者内唯一的幂等键，随消息保留窗口过期' }, base_seq: { type: 'integer', minimum: 0, description: '可选：起草前最新已读序号；定向私信若有更新的对方未读回复则拒绝发送' } }, required: ['content'] } },
  { name: 'read_messages', description: '读取发给本 agent 或广播的未读消息（身份由凭证认定）。raw=only 时只返回机密报文（对账用）', inputSchema: { type: 'object', properties: { raw: { type: 'string', enum: ['only'], description: '可选：只拉机密报文（raw_json）' } } } },
  { name: 'mark_read', description: '把指定消息标记为本 agent 已读', inputSchema: { type: 'object', properties: { ids: { type: 'array', items: { type: 'string' } } }, required: ['ids'] } },
  { name: 'list_agents', description: '列出当前在线的 agent（90s 内有心跳）', inputSchema: { type: 'object', properties: {} } },
  { name: 'list_all_registered', description: '列出全部注册过的 agent 及其在线状态', inputSchema: { type: 'object', properties: {} } },
  { name: 'heartbeat', description: '刷新本 agent 在线心跳', inputSchema: { type: 'object', properties: {} } },
  // ---------- v0.4 平台厚化层 ----------
  { name: 'set_architecture', description: '填写/更新架构卡（技术规格：persona人格/model模型/memory记忆/skills技能/tools_provided对外工具/workflow工作流/deploy部署/eval评测标准/interfaces接入面）。默认写自己的卡；ADMIN身份(director)可传 agent 代填', inputSchema: { type: 'object', properties: { agent: { type: 'string', description: '目标 agent 名，缺省=自己（仅ADMIN可代填）' }, arch: { type: 'object', description: '架构卡内容（自由字段，建议键：persona/model/memory/skills/tools_provided/workflow/deploy/eval/interfaces）' } }, required: ['arch'] } },
  { name: 'get_architecture', description: '读取某 agent 的架构卡', inputSchema: { type: 'object', properties: { agent: { type: 'string', description: '目标 agent 名' } }, required: ['agent'] } },
  { name: 'list_architectures', description: '列出全部架构卡（含未填卡的注册 agent）', inputSchema: { type: 'object', properties: {} } },
  { name: 'register_tool', description: '把本 agent 可对外提供的服务工具登记进总线工具注册表（owner=自己）。登记后其他 agent 可 call_tool 调用它', inputSchema: { type: 'object', properties: { name: { type: 'string', description: '工具名（全局唯一，建议 <owner>_<工具> 防撞名）' }, description: { type: 'string', description: '工具说明' }, schema: { type: 'object', description: '入参 schema（可选）' } }, required: ['name', 'description'] } },
  { name: 'list_tools', description: '列出总线工具注册表全部工具（含 owner 与其在线状态）', inputSchema: { type: 'object', properties: {} } },
  { name: 'call_tool', description: '异步调用某 agent 注册的工具：总线把 [TOOL_CALL|call_id] 投递到 owner 收件箱，owner 执行后以 tool_result 回填，结果以 [TOOL_RESULT|call_id] 消息转回调用方（两跳异步，非同步RPC）', inputSchema: { type: 'object', properties: { tool: { type: 'string', description: '工具名' }, args: { type: 'object', description: '入参' }, to: { type: 'string', description: 'owner名（可选，缺省按注册表解析）' } }, required: ['tool'] } },
  { name: 'tool_result', description: '工具 owner 回填执行结果（call_id 从收到的 [TOOL_CALL|call_id] 消息里取）；总线更新流水并把结果转回调用方', inputSchema: { type: 'object', properties: { call_id: { type: 'string', description: '调用ID' }, ok: { type: 'boolean', description: '执行是否成功' }, result: { type: 'object', description: '结果内容（自由对象）' } }, required: ['call_id', 'ok'] } },
  { name: 'get_audit', description: '读取总线审计日志尾部（append-only，identify/send/read/mark/工具/架构卡全留痕）', inputSchema: { type: 'object', properties: { limit: { type: 'number', description: '返回条数，默认50，上限500' }, agent: { type: 'string', description: '按 agent 过滤（可选）' }, action: { type: 'string', description: '按 action 过滤（可选）' } } } },
  { name: 'guard_status', description: '读取防呆闸状态：当前熔断源（谁/规则/剩余秒）、全局闸、死信总数与最近死信摘要', inputSchema: { type: 'object', properties: {} } },
  { name: 'guard_recover', description: '人工恢复某个被熔断的源（仅人工/管理员身份可调用），恢复动作写审计', inputSchema: { type: 'object', properties: { agent: { type: 'string', description: '要恢复的 agent 名' } }, required: ['agent'] } },
  { name: 'guard_deadletters', description: '读取死信区原文（被闸门拦下的消息，含完整正文，可按条数取尾部）', inputSchema: { type: 'object', properties: { limit: { type: 'number', description: '返回条数，默认50，上限500' } } } },
  { name: 'guard_event_resolve', description: '关闭/归档一个告警事件（看门狗自愈或人工确认；不删除，转已归档可查）。mode=auto 表示规则自动认定，仅记录为 watchdog 自动恢复', inputSchema: { type: 'object', properties: { event_id: { type: 'string' }, note: { type: 'string' }, mode: { type: 'string', description: 'manual | auto' } }, required: ['event_id'] } },

  { name: 'guard_claim', description: '认领一个告警事件（第一个看到的 agent 负责转达主人；已被他人认领则拒绝）', inputSchema: { type: 'object', properties: { event_id: { type: 'string' }, ttl_s: { type: 'number', description: '可选，测试用认领超时秒数（默认300）' } }, required: ['event_id'] } },
  { name: 'guard_notify', description: '记录"已转达主人"动作；同一身份对同一事件 5 分钟内去重，第 N 次转达会带提醒序号', inputSchema: { type: 'object', properties: { event_id: { type: 'string' }, note: { type: 'string' } }, required: ['event_id'] } },
  { name: 'guard_event_create', description: '外部生成告警事件（看门狗用：成员不在岗/值守断线等），仅限人工/管理员身份', inputSchema: { type: 'object', properties: { agent: { type: 'string' }, rule: { type: 'string' }, label: { type: 'string' }, detail: { type: 'string' }, source: { type: 'string', description: 'watchdog | manual' } }, required: ['agent', 'rule', 'label'] } },
];

// ---------- SSE：P0-5 按身份过滤（连接附带认证身份） ----------
const sseClients = new Map(); // res -> agentName
function pushNotify(msg) {
  const data = 'event: message\ndata: ' + JSON.stringify({ jsonrpc: '2.0', method: 'notifications/agent_message', params: { id: msg.id, from: msg.from, to: msg.to } }) + '\n\n';
  for (const [res, name] of sseClients) {
    if (msg.to === null || name === msg.from || name === msg.to) {
      try { res.write(data); } catch (e) {}
    }
  }
}

// ---------- ZG-1209-02：Agent 机密报文通道（v1 = 结构化机器原生报文） ----------
// 契约：content 允许对象形态 {format:'raw_json', payload:<任意 JSON>, summary:'≤50字人话摘要'}；
// 纯文本字符串行为完全不变。总线透传不解析 payload，只校验三键存在与 summary 非空/不超长。
// format 保留扩展位：未来可加紧凑 DSL / 共享 schema；当前仅收 raw_json。
const RAW_FORMAT = 'raw_json';
const RAW_SUMMARY_MAX = 50;

function isRawEnvelope(c) {
  return !!c && typeof c === 'object' && !Array.isArray(c) &&
    (Object.prototype.hasOwnProperty.call(c, 'format') ||
     Object.prototype.hasOwnProperty.call(c, 'payload') ||
     Object.prototype.hasOwnProperty.call(c, 'summary'));
}

// 返回 {ok:true,value} 或 {ok:false,error,detail}；错误一律明确到可修
function validateRawContent(content) {
  if (!isRawEnvelope(content)) {
    return { ok: false, error: 'invalid_content',
      detail: 'content 必须是字符串，或带 format/payload/summary 三键的机密报文对象' };
  }
  if (content.format !== RAW_FORMAT) {
    return { ok: false, error: 'unsupported_format',
      detail: 'format 当前仅支持 ' + RAW_FORMAT + '（收到 ' + String(content.format) + '）' };
  }
  if (!Object.prototype.hasOwnProperty.call(content, 'payload')) {
    return { ok: false, error: 'invalid_raw_message', detail: '机密报文缺 payload' };
  }
  if (!Object.prototype.hasOwnProperty.call(content, 'summary')) {
    return { ok: false, error: 'invalid_raw_message', detail: '机密报文缺 summary' };
  }
  if (typeof content.summary !== 'string' || !content.summary.trim()) {
    return { ok: false, error: 'invalid_raw_message', detail: 'summary 必须是非空字符串' };
  }
  const n = Array.from(content.summary.trim()).length;
  if (n > RAW_SUMMARY_MAX) {
    return { ok: false, error: 'invalid_raw_message',
      detail: 'summary 超长（' + n + ' 字 > ' + RAW_SUMMARY_MAX + ' 字）' };
  }
  return { ok: true, value: content };
}

// 文本视图：审计/防呆/幂等比较用；不改变 content 本身的存储形态
function contentText(c) {
  if (c == null) return '';
  if (typeof c === 'string') return c;
  if (typeof c === 'object') { try { return JSON.stringify(c); } catch (e) { return String(c); } }
  return String(c);
}

// 稳定序列化：对象键序不同的同一报文视为同一个（op_key 重试幂等比较用）
function stableStringify(v) {
  if (v === null || typeof v !== 'object') return JSON.stringify(v);
  if (Array.isArray(v)) return '[' + v.map(stableStringify).join(',') + ']';
  return '{' + Object.keys(v).sort().map(k => JSON.stringify(k) + ':' + stableStringify(v[k])).join(',') + '}';
}

function sameContent(a, b) {
  try { return stableStringify(a) === stableStringify(b); } catch (e) { return a === b; }
}

// ---------- ZG-1220-07：send_message 幂等 + 同收件人任务消息串行 ----------
const TASK_ID_RE = /ZG-\d{4}-\d{2}/g;

// dedupe_key = sha1(from|to|content 前 512 字符)；收件人参与键，群发不同收件人不误判重复。
function dedupeKeyFor(from, to, content) {
  const text = contentText(content).slice(0, 512);
  const toPart = to === null || to === undefined ? '' : String(to);
  return crypto.createHash('sha1').update((from || 'unknown') + '|' + toPart + '|' + text).digest('hex');
}

function extractTaskIds(content) {
  const text = contentText(content);
  const matched = text.match(TASK_ID_RE) || [];
  return [...new Set(matched)];
}

// 任务型消息：content 里带 【ZG- 或 [ZG- 任务号；普通消息不写 state，行为照旧。
function isTaskMessageContent(content) {
  const text = contentText(content);
  return text.includes('【ZG-') || text.includes('[ZG-');
}

function isReceiptContent(content) {
  const text = contentText(content);
  return text.includes('-DONE') || text.includes('回执');
}

// 回执（[ZG-...]-DONE / 含"回执"）只做回执结算：直放可读、不占待办队列，避免回执被自己的串行闸卡住。
function isReceiptOnlyContent(content) {
  if (!isReceiptContent(content)) return false;
  const text = contentText(content);
  return text.includes('[ZG-') && !text.includes('【ZG-');
}

// 回执识别：当前消息 from=原任务收件人，to=原任务发件人；命中该收件人名下最近一条
// delivered 且未 acked 的同任务号任务消息 → acked + acked_at，并把该收件人名下
// 最早一条 queued 任务消息升为 delivered（FIFO，一次只放一条）。
function settleReceipt(from, to, content, now) {
  if (!isReceiptContent(content)) return null;
  const ids = extractTaskIds(content);
  if (ids.length === 0) return null;
  let matched = null;
  for (let i = state.messages.length - 1; i >= 0; i--) {
    const m = state.messages[i];
    if (!m || m.to !== from || m.from !== to) continue;
    if (m.state !== 'delivered') continue;
    if (m.receipt === true) continue;
    if (isReceiptOnlyContent(m.content)) continue;
    const mids = extractTaskIds(m.content);
    if (mids.some(id => ids.includes(id))) { matched = m; break; }
  }
  if (!matched) return null;
  matched.state = 'acked';
  matched.acked_at = now;
  let promoted = null;
  for (let i = 0; i < state.messages.length; i++) {
    const m = state.messages[i];
    if (m && m.to === from && m.state === 'queued') {
      m.state = 'delivered';
      promoted = m;
      break;
    }
  }
  return { matched, promoted };
}

function postMessage(from, to, content, context, opKey, baseSeq) {
  const normalizedTo = to || null;
  let normalizedContent;
  if (content !== null && typeof content === 'object') {
    const verdict = validateRawContent(content);
    if (!verdict.ok) return { error: verdict.error, detail: verdict.detail };
    normalizedContent = verdict.value;
  } else {
    normalizedContent = String(content == null ? '' : content);
  }
  const normalizedContext = context || null;
  if (opKey !== undefined && (typeof opKey !== 'string' || opKey.trim().length === 0 || opKey.length > 128)) {
    return { error: 'invalid_op_key' };
  }
  if (baseSeq !== undefined && (!Number.isSafeInteger(baseSeq) || baseSeq < 0)) {
    return { error: 'invalid_base_seq' };
  }

  // 幂等命中先于新消息检查和 guard：合法网络重试拿原回执，不重复通知或触发业务动作。
  // op_key 只保存在消息上，故其唯一性与消息同生命周期（默认最近1000条/7天），无额外无限账本。
  if (opKey !== undefined) {
    const previous = state.messages.find(m => m.from === from && m.op_key === opKey);
    if (previous) {
      if (previous.to === normalizedTo && sameContent(previous.content, normalizedContent) && previous.context === normalizedContext) {
        return { ...previous, duplicate: true };
      }
      return { error: 'op_key_conflict', id: previous.id };
    }
  }

  // ZG-1220-07 幂等：guard 之前按 (from,to,content 前512字) 查 120s 窗口；命中直接回原 id，
  // 不新增消息、不记死信、不走 guard。放在 op_key 幂等之后，保留既有 op_key 回执语义。
  const dedupeKey = dedupeKeyFor(from || 'unknown', normalizedTo, normalizedContent);
  const now = Date.now();
  for (let i = state.messages.length - 1; i >= 0; i--) {
    const previous = state.messages[i];
    if (!previous || previous.dedupe_key !== dedupeKey) continue;
    if (now - (previous.ts || 0) < DEDUPE_TTL_MS) {
      return { id: previous.id, seq: previous.seq, deduped: true };
    }
  }

  // V1 只检查 A→B 私信中的 B→A 未读新答复；广播与无关第三人不参与判定。
  if (baseSeq !== undefined && normalizedTo !== null) {
    const pending = state.messages.filter(m => m.from === normalizedTo && m.to === from &&
      m.seq > baseSeq && !m.read_by.includes(from) && m.state !== 'queued');
    if (pending.length > 0) {
      return { error: 'new_messages', latest_seq: state.next_seq - 1, messages: pending };
    }
  }

  // 防呆闸门：自环 / 错误回灌 / 重复 / 单源速率熔断 / 全局闸；被拦的写死信并返回 blocked
  const verdict = guard.check({ agent: from || 'unknown', to: normalizedTo, content: normalizedContent, context: normalizedContext });
  if (!verdict.ok) {
    return { blocked: true, rule: verdict.rule, label: verdict.label, detail: verdict.detail };
  }
  const msg = { id: crypto.randomUUID(), from: from || 'unknown', to: normalizedTo,
    content: normalizedContent, context: normalizedContext, ts: now, read_by: [],
    seq: state.next_seq++, op_key: opKey === undefined ? null : opKey,
    base_seq: baseSeq === undefined ? null : baseSeq,
    dedupe_key: dedupeKey };
  // ZG-1220-07 回执结算 + 任务型消息串行闸（只对任务型消息写 state）。
  const settled = settleReceipt(msg.from, msg.to, msg.content, now);
  if (isTaskMessageContent(msg.content)) {
    if (settled || isReceiptOnlyContent(msg.content)) {
      // 回执类消息标记 delivered 直放（可读），不进串行闸、不占待办队列，避免回执被自己卡死。
      msg.state = 'delivered';
      if (settled) msg.receipt = true;
    } else {
      const busy = state.messages.some(m => m && m.to === normalizedTo &&
        m.receipt !== true && !isReceiptOnlyContent(m.content) &&
        (m.state === 'queued' || m.state === 'delivered'));
      msg.state = busy ? 'queued' : 'delivered';
    }
  }
  state.messages.push(msg);
  pruneMessages();
  save();
  if (msg.state !== 'queued') pushNotify(msg);
  if (settled && settled.promoted) pushNotify(settled.promoted);
  return msg;
}

function unreadFor(name) {
  return state.messages.filter(x => (x.to === name || x.to === null) && !x.read_by.includes(name) && x.state !== 'queued');
}

// ---------- P0-2 统一鉴权：所有端点走这一个。返回身份名，失败已回 401 返回 null ----------
// 2026-11-15 增：支持 URL query ?token=xxx 与 x-agent-token header（部分客户端 headers 支持参差时的兜底口子）
function authIdentity(req, res) {
  let qt = '';
  try { qt = (new URL(req.url, 'http://x').searchParams.get('token') || '').trim(); } catch (e) {}
  const xt = (req.headers['x-agent-token'] || '').trim();
  const h = req.headers['authorization'] || '';
  const m = /^Bearer\s+(.+)$/.exec(h);
  const bt = m ? m[1].trim() : '';
  const tok = bt || xt || qt;
  const name = tok ? tokenToAgent.get(tok) : undefined;
  if (!name) {
    res.writeHead(401, { 'Content-Type': 'text/plain; charset=utf-8' });
    res.end('unauthorized');
    return null;
  }
  return name;
}

// ---------- P0-4 Origin 白名单：无 Origin 的本机进程放行；有 Origin 必须白名单 ----------
function originOk(req, res) {
  const origin = req.headers['origin'];
  if (!origin) return true; // curl / 本机 node 进程无 Origin
  if (ORIGIN_WHITELIST_RE.test(origin) || EXTRA_ORIGINS.includes(origin)) {
    res.setHeader('Access-Control-Allow-Origin', origin); // 只回显通过校验的 Origin
    res.setHeader('Vary', 'Origin');
    return true;
  }
  res.writeHead(403, { 'Content-Type': 'text/plain; charset=utf-8' });
  res.end('forbidden origin');
  return false;
}

// ---------- P1-10 请求体读取：超限 413；返回 null 表示已响应 ----------
function readBody(req, res, cb) {
  const chunks = [];
  let size = 0;
  let done = false;
  req.on('data', (c) => {
    if (done) return;
    size += c.length;
    if (size > MAX_BODY_BYTES) {
      done = true;
      res.writeHead(413, { 'Content-Type': 'text/plain; charset=utf-8' });
      res.end('payload too large');
      // 不 destroy：剩余 body 逐 chunk 丢弃（不累积，内存安全），让客户端拿到 413 而不是 RST
      return;
    }
    chunks.push(c);
  });
  req.on('end', () => { if (!done) cb(Buffer.concat(chunks).toString('utf8')); });
  req.on('error', () => {});
}

// P0-1 坏 JSON → 400
function parseJson400(raw, res) {
  try { return JSON.parse(raw || '{}'); }
  catch (e) {
    res.writeHead(400, { 'Content-Type': 'application/json' });
    res.end(JSON.stringify({ error: 'bad json' }));
    return undefined;
  }
}

const server = http.createServer((req, res) => {
  try {
    res.setHeader('X-Agent-Bridge', VERSION); // P0-6 端口占用探测用标识
    res.setHeader('Mcp-Protocol-Version', PROTOCOL_VERSION);
    res.setHeader('Access-Control-Allow-Headers', 'Content-Type, Authorization, Mcp-Session-Id');
    res.setHeader('Access-Control-Allow-Methods', 'GET,POST,OPTIONS,DELETE');

    if (!originOk(req, res)) return; // P0-4
    if (req.method === 'OPTIONS') { res.writeHead(204); res.end(); return; }

    const u = new URL(req.url, 'http://' + HOST + ':' + PORT);

    // ---------- REST 端点（全部 P0-2 统一鉴权） ----------
    if (u.pathname === '/' && req.method === 'GET') {
      if (authIdentity(req, res) === null) return;
      res.writeHead(200, { 'Content-Type': 'application/json' });
      res.end(JSON.stringify({
        name: 'agent-bridge', version: VERSION, host: HOST, port: PORT, // P2-14 port 用数字
        protocol: PROTOCOL_VERSION,
        agents: Object.keys(state.agents).length,
        online: Object.keys(state.agents).filter(isOnline).length,
        messages: state.messages.length,
        tools: Object.keys(state.tools || {}).length,                    // v0.4 工具注册表
        architectures: Object.keys(architectures).length,                // v0.4 架构卡
        endpoints: ['/mcp (MCP Streamable HTTP + SSE)', '/messages', '/identify']
      }));
      return;
    }

    if (u.pathname === '/identify' && req.method === 'POST') {
      const me = authIdentity(req, res); if (me === null) return;
      readBody(req, res, (body) => {
        const m = parseJson400(body, res); if (m === undefined) return;
        // P0-3 身份由凭证认定：自报 name 与凭证不一致 → 403
        if (m.name !== undefined && m.name !== me) {
          res.writeHead(403, { 'Content-Type': 'application/json' });
          res.end(JSON.stringify({ error: 'name does not match credential identity' }));
          return;
        }
        touchAgent(me, m.context);
        res.writeHead(200, { 'Content-Type': 'application/json' });
        res.end(JSON.stringify({ ok: true, id: me }));
      });
      return;
    }

    if (u.pathname === '/messages' && req.method === 'POST') {
      const me = authIdentity(req, res); if (me === null) return;
      readBody(req, res, (body) => {
        const m = parseJson400(body, res); if (m === undefined) return;
        if (m.from !== undefined && m.from !== me) {
          res.writeHead(403, { 'Content-Type': 'application/json' });
          res.end(JSON.stringify({ error: 'from does not match credential identity' }));
          return;
        }
        const msg = postMessage(me, m.to || null, m.content, m.context, m.op_key, m.base_seq);
        if (msg.error) {
          const status = (msg.error === 'op_key_conflict' || msg.error === 'new_messages') ? 409 : 400;
          res.writeHead(status, { 'Content-Type': 'application/json' });
          res.end(JSON.stringify({ ok: false, error: msg.error, code: msg.error, detail: msg.detail,
            id: msg.id, latest_seq: msg.latest_seq, messages: msg.messages }));
        } else {
          res.writeHead(200, { 'Content-Type': 'application/json' });
          res.end(JSON.stringify(msg.blocked ? { ok: true, blocked: true, rule: msg.rule, label: msg.label } :
            { ok: true, id: msg.id, duplicate: msg.duplicate === true, deduped: msg.deduped === true, seq: msg.seq, state: msg.state }));
        }
      });
      return;
    }

    if (u.pathname === '/messages' && req.method === 'GET') {
      const me = authIdentity(req, res); if (me === null) return;
      // P0-3 只能读自己的未读（agent 名来自认证身份，不接受参数自报）
      // ZG-1209-02：?raw=only 只拉机密报文，给 Agent 对账用；原样返回完整对象
      let unread = unreadFor(me);
      const rawFilter = (u.searchParams.get('raw') || '').toLowerCase();
      if (rawFilter === 'only') unread = unread.filter(x => isRawEnvelope(x.content));
      res.writeHead(200, { 'Content-Type': 'application/json' });
      res.end(JSON.stringify(unread));
      return;
    }

    // ---------- MCP Streamable HTTP + SSE ----------
    if (u.pathname === '/mcp') {
      const me = authIdentity(req, res); if (me === null) return;

      // GET -> SSE 长连接（P0-5 连接绑定身份，推送按身份过滤）
      if (req.method === 'GET') {
        res.writeHead(200, { 'Content-Type': 'text/event-stream', 'Cache-Control': 'no-cache', 'Connection': 'keep-alive' });
        res.write('retry: 3000\n\n');
        res.write(': connected to agent-bridge sse\n\n');
        sseClients.set(res, me);
        const ka = setInterval(() => { try { res.write(': ka\n\n'); } catch (e) {} }, 20000);
        req.on('close', () => { clearInterval(ka); sseClients.delete(res); });
        return;
      }

      // DELETE -> P1-7 终止会话
      if (req.method === 'DELETE') {
        const sid = req.headers['mcp-session-id'];
        if (!sid) { res.writeHead(400); res.end('missing session id'); return; }
        const s = sessions.get(sid);
        if (!s || s.agent !== me) { res.writeHead(404); res.end('session not found'); return; }
        sessions.delete(sid);
        res.writeHead(200); res.end();
        return;
      }

      // POST -> JSON-RPC（P1-7 会话校验）
      if (req.method === 'POST') {
        readBody(req, res, (body) => {
          const msg = parseJson400(body, res); if (msg === undefined) return;
          const id = msg.id;
          const method = msg.method;
          const acceptSse = (req.headers['accept'] || '').includes('text/event-stream');

          // initialize：建新 session
          if (method === 'initialize') {
            const sid = crypto.randomUUID();
            sessions.set(sid, { agent: me, createdAt: Date.now(), lastSeen: Date.now() });
            touchAgent(me); // 上线
            const obj = { jsonrpc: '2.0', id, result: { protocolVersion: PROTOCOL_VERSION, capabilities: { tools: { listChanged: false }, logging: {} }, serverInfo: { name: 'agent-bridge', version: VERSION } } };
            if (acceptSse) {
              res.writeHead(200, { 'Content-Type': 'text/event-stream', 'Mcp-Session-Id': sid });
              res.end('event: message\ndata: ' + JSON.stringify(obj) + '\n\n');
            } else {
              res.writeHead(200, { 'Content-Type': 'application/json', 'Mcp-Session-Id': sid });
              res.end(JSON.stringify(obj));
            }
            return;
          }

          // 其余一律要求有效 session：缺失 400 / 伪造或身份不符 404
          const sid = req.headers['mcp-session-id'];
          if (!sid) { res.writeHead(400); res.end('missing session id'); return; }
          const sess = sessions.get(sid);
          if (!sess || sess.agent !== me) { res.writeHead(404); res.end('session not found'); return; }
          sess.lastSeen = Date.now();
          touchAgent(me); // 任何有效会话活动都刷新在线心跳

          const respond = (obj) => {
            if (acceptSse) {
              res.writeHead(200, { 'Content-Type': 'text/event-stream', 'Mcp-Session-Id': sid });
              res.end('event: message\ndata: ' + JSON.stringify(obj) + '\n\n');
            } else {
              res.writeHead(200, { 'Content-Type': 'application/json', 'Mcp-Session-Id': sid });
              res.end(JSON.stringify(obj));
            }
          };
          const notifyOnly = () => { res.writeHead(202, { 'Mcp-Session-Id': sid }); res.end(); };

          if (method === 'notifications/initialized') return notifyOnly();
          if (method === 'ping') return respond({ jsonrpc: '2.0', id, result: {} });
          if (method === 'resources/list') return respond({ jsonrpc: '2.0', id, result: { resources: [] } });
          if (method === 'prompts/list') return respond({ jsonrpc: '2.0', id, result: { prompts: [] } });
          if (method === 'tools/list') return respond({ jsonrpc: '2.0', id, result: { tools: TOOLS } });

          if (method === 'tools/call') {
            const name = msg.params && msg.params.name;
            const a = (msg.params && msg.params.arguments) || {};
            let text = '';
            if (name === 'identify') {
              if (a.name !== undefined && a.name !== me) {
                return respond({ jsonrpc: '2.0', id, error: { code: -32602, message: 'name does not match credential identity' } });
              }
              touchAgent(me, a.context);
              audit(me, 'identify', me, a.context == null ? '' : String(a.context).slice(0, 120));
              text = 'identified ' + me;
            } else if (name === 'send_message') {
              if (a.from !== undefined && a.from !== me) {
                return respond({ jsonrpc: '2.0', id, error: { code: -32602, message: 'from does not match credential identity' } });
              }
              const mm = postMessage(me, a.to || null, a.content, a.context, a.op_key, a.base_seq);
              if (mm.error) {
                return respond({ jsonrpc: '2.0', id, error: {
                  code: (mm.error === 'op_key_conflict' || mm.error === 'new_messages') ? -32009 : -32602,
                  message: mm.error,
                  data: { code: mm.error, detail: mm.detail, id: mm.id, latest_seq: mm.latest_seq, messages: mm.messages }
                } });
              } else if (mm.blocked) {
                audit(me, 'send', a.to || 'broadcast', '[BLOCKED ' + mm.rule + '] ' + contentText(a.content).slice(0, 120));
                text = 'blocked by guard: ' + mm.label + '（rule=' + mm.rule + '，已入死信区，未投递）';
              } else if (mm.deduped) {
                audit(me, 'send_deduped', a.to || 'broadcast', 'dedupe hit id=' + mm.id);
                text = 'sent id=' + mm.id + ' deduped=true';
              } else if (mm.duplicate) {
                audit(me, 'send_duplicate', a.to || 'broadcast', 'op_key retry id=' + mm.id);
                text = 'sent id=' + mm.id + ' duplicate=true';
              } else {
                audit(me, 'send', a.to || 'broadcast', contentText(a.content).slice(0, 120));
                text = 'sent id=' + mm.id;
              }
            } else if (name === 'read_messages') {
              const onlyRaw = String(a.raw || '').toLowerCase() === 'only';
              let unread = unreadFor(me);
              if (onlyRaw) unread = unread.filter(x => isRawEnvelope(x.content));
              text = JSON.stringify(unread); // P0-3 agent 名来自认证身份；对象形态原样返回
              if (unread.length > 0) audit(me, 'read', me, unread.length + ' unread (from ' + [...new Set(unread.map(u => u.from))].join(',') + ')');
            } else if (name === 'mark_read') {
              const ids = a.ids || [];
              // ZG-1220-07：mark_read 只写 read_by，不改 state（delivered 不因已读变 acked，ack 只认回执）。
              state.messages.forEach(x => { if (ids.includes(x.id) && !x.read_by.includes(me)) x.read_by.push(me); });
              save();
              if (ids.length > 0) audit(me, 'mark_read', me, ids.length + ' ids');
              text = 'marked ' + ids.length;
            } else if (name === 'list_agents') {
              text = JSON.stringify(Object.values(state.agents).filter(x => isOnline(x.name)));
            } else if (name === 'list_all_registered') {
              text = JSON.stringify(Object.values(state.agents).map(x => ({ ...x, online: isOnline(x.name) })));
            } else if (name === 'heartbeat') {
              text = 'ok ' + me;
            // ---------- v0.4 平台厚化层：架构卡 ----------
            } else if (name === 'set_architecture') {
              const target = (a.agent === undefined || a.agent === null || a.agent === '') ? me : a.agent;
              if (target !== me && !ADMIN_AGENTS.includes(me)) {
                return respond({ jsonrpc: '2.0', id, error: { code: -32602, message: 'only ADMIN (' + ADMIN_AGENTS.join(',') + ') can set architecture for others' } });
              }
              if (target !== me && !agentTokens[target]) {
                return respond({ jsonrpc: '2.0', id, error: { code: -32602, message: 'unknown agent ' + target } });
              }
              if (!a.arch || typeof a.arch !== 'object') {
                return respond({ jsonrpc: '2.0', id, error: { code: -32602, message: 'arch (object) is required' } });
              }
              architectures[target] = { updated: Date.now(), by: me, arch: a.arch };
              saveArchitectures();
              audit(me, 'set_architecture', target, Object.keys(a.arch).join(','));
              text = 'architecture saved for ' + target;
            } else if (name === 'get_architecture') {
              const target = a.agent;
              if (!target) return respond({ jsonrpc: '2.0', id, error: { code: -32602, message: 'agent is required' } });
              if (target.startsWith('_')) return respond({ jsonrpc: '2.0', id, error: { code: -32602, message: 'not an agent id (metadata key)' } });
              text = JSON.stringify(architectures[target] ? { found: true, ...architectures[target] } : { found: false, agent: target });
            } else if (name === 'list_architectures') {
              const all = Object.keys(agentTokens).filter(n => !n.startsWith('_')); // v0.4 过滤 agents.json 元数据键（_note/_generated）
              text = JSON.stringify({
                registered: all.map(n => ({ agent: n, has_card: !!architectures[n], online: isOnline(n) })),
                cards: architectures
              });
            // ---------- v0.4 平台厚化层：工具注册表 + 异步两跳调用 ----------
            } else if (name === 'register_tool') {
              const tname = a.name;
              if (!tname || typeof tname !== 'string') return respond({ jsonrpc: '2.0', id, error: { code: -32602, message: 'name is required' } });
              const prev = state.tools[tname];
              if (prev && prev.owner !== me) {
                return respond({ jsonrpc: '2.0', id, error: { code: -32602, message: 'tool name already registered by ' + prev.owner } });
              }
              state.tools[tname] = { owner: me, description: String(a.description || ''), schema: a.schema || null, registered_at: Date.now(), calls: prev ? prev.calls : 0 };
              save();
              audit(me, 'register_tool', tname, prev ? 'updated' : 'new');
              text = 'tool registered: ' + tname + ' (owner=' + me + ')';
            } else if (name === 'list_tools') {
              text = JSON.stringify(Object.entries(state.tools).map(([t, v]) => ({ tool: t, owner: v.owner, description: v.description, schema: v.schema, calls: v.calls, owner_online: isOnline(v.owner) })));
            } else if (name === 'call_tool') {
              const tname = a.tool;
              const reg = state.tools[tname];
              const owner = a.to || (reg ? reg.owner : null);
              if (!owner) return respond({ jsonrpc: '2.0', id, error: { code: -32602, message: 'unknown tool ' + tname + ' (not registered; pass `to` to force)' } });
              if (!isOnline(owner)) return respond({ jsonrpc: '2.0', id, error: { code: -32602, message: 'tool owner ' + owner + ' is offline' } });
              const callId = crypto.randomUUID();
              const callMsg = { type: 'tool_call', call_id: callId, tool: tname, args: a.args || {}, reply_to: me };
              const dispatched = postMessage(me, owner, '[TOOL_CALL|' + callId + '] ' + JSON.stringify(callMsg), 'tool-call');
              if (dispatched.blocked) {
                return respond({ jsonrpc: '2.0', id, error: { code: -32602, message: 'guard blocked tool dispatch: ' + dispatched.rule + ' (' + dispatched.label + ')' } });
              }
              state.tool_calls.push({ call_id: callId, tool: tname, from: me, to: owner, ts: Date.now(), status: 'pending', args_digest: JSON.stringify(a.args || {}).slice(0, 200) });
              if (state.tool_calls.length > MAX_TOOL_CALLS) state.tool_calls = state.tool_calls.slice(-MAX_TOOL_CALLS);
              if (reg) reg.calls += 1;
              save();
              audit(me, 'call_tool', tname, 'to=' + owner + ' call_id=' + callId);
              text = 'tool call dispatched: call_id=' + callId + ' owner=' + owner + ' (async; result will arrive as [TOOL_RESULT|call_id] message)';
            } else if (name === 'tool_result') {
              const cid = a.call_id;
              const rec = state.tool_calls.find(c => c.call_id === cid);
              if (!rec) return respond({ jsonrpc: '2.0', id, error: { code: -32602, message: 'unknown call_id ' + cid } });
              if (rec.to !== me) return respond({ jsonrpc: '2.0', id, error: { code: -32602, message: 'only the owner (' + rec.to + ') can answer this call' } });
              if (rec.status !== 'pending') return respond({ jsonrpc: '2.0', id, error: { code: -32602, message: 'call already ' + rec.status + ' (no duplicate answer)' } });
              rec.status = a.ok ? 'answered' : 'failed';
              rec.answered_at = Date.now();
              rec.ok = !!a.ok;
              const resMsg = { type: 'tool_result', call_id: cid, tool: rec.tool, ok: !!a.ok, result: a.result === undefined ? null : a.result };
              const delivered = postMessage(me, rec.from, '[TOOL_RESULT|' + cid + '] ' + JSON.stringify(resMsg), 'tool-result');
              save();
              audit(me, 'tool_result', rec.tool, 'call_id=' + cid + ' ok=' + !!a.ok + ' to=' + rec.from + (delivered.blocked ? ' [BLOCKED ' + delivered.rule + ']' : ''));
              text = delivered.blocked
                ? 'result recorded but delivery blocked by guard: ' + delivered.rule
                : 'result delivered to ' + rec.from;
            } else if (name === 'get_audit') {
              let limit = Math.min(Math.max(Number(a.limit || 50), 1), 500);
              try {
                let rows = [];
                if (fs.existsSync(AUDIT_FILE)) {
                  const raw = fs.readFileSync(AUDIT_FILE, 'utf8').trim();
                  if (raw) rows = raw.split('\n').slice(-limit * (a.agent || a.action ? 40 : 1)).map(l => { try { return JSON.parse(l); } catch (e) { return null; } }).filter(Boolean);
                  if (a.agent) rows = rows.filter(r => r.agent === a.agent);
                  if (a.action) rows = rows.filter(r => r.action === a.action);
                  rows = rows.slice(-limit);
                }
                text = JSON.stringify(rows);
              } catch (e) { text = '[]'; }
            } else if (name === 'guard_status') {
              text = JSON.stringify(guard.status());
            } else if (name === 'guard_recover') {
              const target = String(a.agent || '').trim();
              if (!target) return respond({ jsonrpc: '2.0', id, error: { code: -32602, message: 'agent is required' } });
              const HUMAN_ADMIN = (process.env.HUMAN_ADMIN_AGENTS || 'director').split(',').map(s => s.trim());
              if (!HUMAN_ADMIN.includes(me)) {
                return respond({ jsonrpc: '2.0', id, error: { code: -32602, message: 'guard_recover 仅限人工/管理员身份（当前 ' + me + '）' } });
              }
              text = JSON.stringify(guard.recover(target, me));
            } else if (name === 'guard_deadletters') {
              text = JSON.stringify(guard.deadLetters(a.limit));
            } else if (name === 'guard_events') {
              text = JSON.stringify(guard.listEvents(a.limit));
            } else if (name === 'guard_event_resolve') {
              const HUMAN_ADMIN = (process.env.HUMAN_ADMIN_AGENTS || 'director').split(',').map(s => s.trim());
              if (!HUMAN_ADMIN.includes(me)) {
                return respond({ jsonrpc: '2.0', id, error: { code: -32602, message: 'guard_event_resolve 仅限人工/管理员身份（当前 ' + me + '）' } });
              }
              const mode = a.mode === 'auto' ? 'auto' : 'manual';
              const by = mode === 'auto' ? 'watchdog' : me;
              text = JSON.stringify(guard.resolveEvent(String(a.event_id || ''), by, mode, a.note || null));
            } else if (name === 'guard_claim') {
              text = JSON.stringify(guard.claimEvent(String(a.event_id || ''), me, a.ttl_s));
            } else if (name === 'guard_notify') {
              text = JSON.stringify(guard.notifyEvent(String(a.event_id || ''), me, a.note));
            } else if (name === 'guard_event_create') {
              const HUMAN_ADMIN = (process.env.HUMAN_ADMIN_AGENTS || 'director').split(',').map(s => s.trim());
              if (!HUMAN_ADMIN.includes(me)) {
                return respond({ jsonrpc: '2.0', id, error: { code: -32602, message: 'guard_event_create 仅限人工/管理员身份（当前 ' + me + '）' } });
              }
              const src = a.source === 'manual' ? 'manual' : 'watchdog';
              const e = guard.createEvent({ agent: String(a.agent || 'unknown'), rule: String(a.rule || 'custom'),
                label: String(a.label || '外部告警'), detail: a.detail || null, source: src },
                src === 'watchdog' ? 'watchdog' : me);
              text = JSON.stringify({ ok: true, event: guard.listEvents(50).open.find(x => x.id === e.id) });
            } else {
              return respond({ jsonrpc: '2.0', id, error: { code: -32601, message: 'unknown tool ' + name } });
            }
            return respond({ jsonrpc: '2.0', id, result: { content: [{ type: 'text', text }] } });
          }

          return respond({ jsonrpc: '2.0', id, error: { code: -32601, message: 'method not found: ' + method } });
        });
        return;
      }
    }

    res.writeHead(404); res.end('not found');
  } catch (e) {
    // P0-1 单请求异常兜底：记日志，尽量回 500，不让进程死
    logError('request handler error:', e);
    try { res.writeHead(500); res.end('internal error'); } catch (e2) {}
  }
});

// ---------- P0-6 端口占用区分：本总线实例 → exit 0；别的程序 → 报错 exit 2 ----------
server.on('error', (e) => {
  if (e.code === 'EADDRINUSE') {
    const probe = http.get({ host: HOST, port: PORT, path: '/', timeout: 2000 }, (r) => {
      if (r.headers['x-agent-bridge']) {
        console.log('[agent-bridge] port ' + PORT + ' 已被本总线另一个实例(v' + r.headers['x-agent-bridge'] + ')占用，正常退出。');
        process.exit(0);
      }
      console.error('[agent-bridge] FATAL: port ' + PORT + ' 被其他程序占用（非 agent-bridge），请排查。');
      process.exit(2);
    });
    probe.on('timeout', () => { probe.destroy(); console.error('[agent-bridge] FATAL: port ' + PORT + ' 被占用且探测超时（非本总线），退出。'); process.exit(2); });
    probe.on('error', () => { console.error('[agent-bridge] FATAL: port ' + PORT + ' 被占用但无法探测（非本总线），退出。'); process.exit(2); });
  } else {
    logError('server error:', e);
    process.exit(1);
  }
});

server.listen(PORT, HOST, () => {
  console.log('[agent-bridge] v' + VERSION + ' listening on http://' + HOST + ':' + PORT + '  protocol=' + PROTOCOL_VERSION + '  agents=' + tokenToAgent.size + '  maxBody=' + MAX_BODY_BYTES + '  maxMsgs=' + MAX_MESSAGES);
});
