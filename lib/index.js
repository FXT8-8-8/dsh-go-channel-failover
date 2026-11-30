/**
 * local-channel-failover —— 渠道额度耗尽自动切换（零侵入版）
 *
 * 【硬约束】
 *   1. 不修改 dsh-go 的任何文件（cordis.patch.yml / package.json 等一律只读）。
 *   2. 关闭或卸载本插件后，dsh-go 完全照旧，不影响任何模型的正常使用。
 *
 * 【怎么做到"一次请求内连续切换直到成功"】
 *   引擎在每次模型请求前都会经过 `llm/stream` waterfall。插件在这里插手：
 *     - 原渠道可用 → 原样放行（零开销、零干扰）
 *     - 原渠道已摘除 / 首字前失败 → 插件按候选顺序直连其它真实渠道，
 *       第一个出字的渠道胜出，客户端全程无感、不用重发。
 *
 * 【什么情况切换】
 *   额度耗尽（余额/积分/各种每日额度…全称呼）、key 失效、模型不存在、内容审核、连接失败。
 *   其余（限流、5xx、参数错误）原样返回，不切。
 *
 * 【摘除策略】
 *   每日额度类 → 过了当天 24 点后探测一次，通过才回池
 *   余额不足 / key 失效  → 粘性，等充值或换 key 后在面板手动恢复
 *   模型不存在 / 内容审查 → 只摘「渠道×模型」，不摘整条渠道
 *   连接失败           → 短冷却（5 分钟）后自动重试
 */
import fs from 'node:fs';
import path from 'node:path';
import { execFileSync } from 'node:child_process';
import { createRequire } from 'node:module';
import { toOpenAIMessages, toOpenAITools, parseSSE, sseError } from './adapter.js';

const HERE = path.dirname(new URL(import.meta.url).pathname);
const DATA_DIR = path.join(HERE, '..', 'data');
const DSH_HOME = process.env.DSH_HOME || path.join(process.env.HOME || '/root', '.dsh');
/** 在几个候选里挑真实存在的那个：换个装法、别人的机器都能找到自己的配置 */
function pickPath(rel) {
  const cands = [
    path.join(DSH_HOME, rel),
    path.join(process.env.HOME || '/root', '.dsh', rel),
    path.join('/root', '.dsh', rel),
  ];
  for (const p of cands) {
    try { fs.statSync(p); return p; } catch { /* 下一个 */ }
  }
  return cands[0];
}
const PATCH_PATH = pickPath('profiles/web/cordis.patch.yml');
const CREDS_PATH = pickPath('.credentials.yaml');
const STATE_PATH = path.join(DATA_DIR, 'state.json');
const CHAIN_PATH = path.join(DATA_DIR, 'chain.json');
const ROUTING_PATH = path.join(DATA_DIR, 'routing.json');
const HISTORY_PATH = path.join(DATA_DIR, 'switch-history.json');
const PANEL_UI_PATH = path.join(DATA_DIR, 'panel-ui.json');
const CHANNELS_PATH = path.join(DATA_DIR, 'channels.json');
const GROUPS_PATH = path.join(DATA_DIR, 'model-groups.json');


let LOGGER = (...a) => console.log(new Date().toISOString(), ...a);

// ---------------------------------------------------------------- 面板折叠状态
const SECTION_DEFAULT = { current: true, chain: true, channels: true, failures: true, history: true, groups: true };
function readPanelUi() {
  try { return { ...SECTION_DEFAULT, ...(JSON.parse(fs.readFileSync(PANEL_UI_PATH, 'utf8')) || {}) }; }
  catch { return { ...SECTION_DEFAULT }; }
}
function writePanelUi(ui) {
  try { fs.writeFileSync(PANEL_UI_PATH, JSON.stringify(ui, null, 2)); } catch { /* ignore */ }
}

// ---------------------------------------------------------------- 日志
// 按天一个文件：data/logs/failover-YYYYMMDD.log，单文件超 2MB 追加序号滚动，
// 只保留最近 7 天，更早的在写日志时顺手删掉（只看自己的日志目录，不做全盘遍历）。
const LOG_DIR = path.join(HERE, '..', 'logs');   // 插件根目录下的 logs/，跟状态数据分开
const LOG_KEEP_DAYS = 7;
const LOG_MAX_BYTES = 2 * 1024 * 1024;
let logDay = '';
let prunedDay = '';

function dayStamp(d = new Date()) {
  const m = String(d.getMonth() + 1).padStart(2, '0');
  const dd = String(d.getDate()).padStart(2, '0');
  return `${d.getFullYear()}${m}${dd}`;
}

function logFilePath() {
  const day = dayStamp();
  if (day !== logDay) {
    try { fs.mkdirSync(LOG_DIR, { recursive: true }); } catch { /* ignore */ }
    logDay = day;
  }
  return path.join(LOG_DIR, `failover-${day}.log`);
}

/** 删掉超过保留天数的日志文件（只处理本目录下的 failover-*.log） */
function pruneLogs() {
  const today = dayStamp();
  if (prunedDay === today) return;   // 每天只扫一次
  prunedDay = today;
  try {
    const now = Date.now();
    for (const name of fs.readdirSync(LOG_DIR)) {
      if (!/^failover.*\.log$/.test(name)) continue;   // 含旧版 failover.log
      const p = path.join(LOG_DIR, name);
      try {
        const st = fs.statSync(p);
        if (now - st.mtimeMs > LOG_KEEP_DAYS * 86400_000) {
          fs.unlinkSync(p);
          LOGGER?.('[log] 删除过期日志', name);
        }
      } catch { /* 单个文件失败不影响其它 */ }
    }
  } catch { /* 目录还不存在 */ }
  // 旧版探针文件（面板自己开的那份）：合并进统一管道后不再写，超过 7 天清掉
  try {
    const legacy = path.join(DATA_DIR, 'probe.log');
    const st = fs.statSync(legacy);
    if (Date.now() - st.mtimeMs > LOG_KEEP_DAYS * 86400_000) {
      fs.unlinkSync(legacy);
      LOGGER?.('[log] 删除过期探针文件 probe.log');
    }
  } catch { /* 没有这个文件 */ }
}


function fileLog(line) {
  try {
    pruneLogs();
    const p = logFilePath();
    fs.appendFileSync(p, line + '\n');
    let size = 0;
    try { size = fs.statSync(p).size; } catch { size = 0; }
    if (size > LOG_MAX_BYTES) {
      try { fs.renameSync(p, p.replace(/\.log$/, `.${Date.now()}.log`)); } catch { /* ignore */ }
    }
  } catch { /* 日志失败不影响主流程 */ }
}
const log = (...a) => {
  let tail = '';
  try {
    tail = a.map((x) => {
      if (typeof x === 'string') return x;
      try { return JSON.stringify(x); } catch { return String(x); }
    }).join(' ');
    fileLog(`${new Date().toISOString()} ${tail}`);
  } catch { /* ignore */ }
  try { LOGGER(...a); } catch {}
};

/** 插件上下文引用：sessions 服务在 apply 时可能还没就绪，必须运行时惰性取 */
let PLUGIN_CTX = null;

/** 拿到 sessions 服务（每次现取，避免插件先于会话服务加载时永久拿到 null） */
function sessionsService() {
  try {
    const s = PLUGIN_CTX?.get?.('sessions', false);
    if (s) return s;
  } catch { /* ignore */ }
  return null;
}

/** 引擎 llm 服务（每次现取，插件先于它就绪时也能补上） */
function llmService() {
  try { return PLUGIN_CTX?.get?.('llm', false) ?? null; } catch { return null; }
}

/**
 * 摘除/恢复改变了「哪些渠道在弹窗里可见」，必须广播 llm/adapters-updated。
 * App 的「选择模型」弹窗把 modelCatalog 缓存在 status==='ready' 的 store 里，
 * 只在收到该事件时才重取（dsh-client-ui-model-selection）。不广播 = 恢复后
 * 旧对话凭缓存还能看到、新对话按缓存永远不显示，怎么点都不刷新。
 */
function broadcastCatalogChanged() {
  try {
    const llm = llmService();
    if (llm && typeof llm.emitAdaptersUpdated === 'function') llm.emitAdaptersUpdated();
  } catch { /* 广播失败不影响已保存的状态 */ }
  // 与 channel-pack 同规格：服务方法之外再走一次 ctx 事件，两路都发才稳
  try { PLUGIN_CTX?.emit?.('llm/adapters-updated'); } catch { /* ignore */ }
}
/** 引擎账号服务（DeepSeek Account 的余额接口，与「账号」页同源） */
function accountService() {
  try { return PLUGIN_CTX?.get?.('deepseekAccount', false) ?? null; } catch { return null; }
}

/**
 * 渠道显示名实时读取：先问引擎，读不到再回落配置文件。
 * 名字是每台机器自己的，不写死、不缓存成死值。
 */
function engineNames() {
  const llm = llmService();
  if (!llm) return null;
  const clean = (v) => String(v ?? '').replace(/\u200b/g, '').trim();
  const map = new Map();
  try {
    for (const p of llm.listProviders?.() ?? []) {
      const id = p?.id;
      if (id) map.set(id, clean(p.name) || id);
    }
    for (const p of llm.listConfigurableProviders?.() ?? []) {
      const id = p?.provider;
      if (!id) continue;
      const n = clean(p.displayName);
      if (n) map.set(id, n);
    }
  } catch (e) {
    log('[providers] 引擎读取渠道名失败，回落配置文件:', e?.message ?? e);
    return null;
  }
  return map.size ? map : null;
}

/** 池渠道每轮的起点：sessionId → { origin, written }，避免写回后起点漂移 */
const poolOrigin = new Map();


/** 把请求的模型换回本轮起点（用户手动换模型时起点会更新，不会被困住） */
function withOrigin(options) {
  const sid = options?.sessionId ? String(options.sessionId) : '';
  const rec = sid ? poolOrigin.get(sid) : null;
  if (!rec?.origin || !options?.model) return options;
  if (modelKey(options.model) === modelKey(rec.origin)) return options;
  return { ...options, model: rec.origin };
}

/** 本次引擎进程里，各会话当前实际在用的渠道（面板「当前渠道」用） */
const served = new Map();

/** 切换长条：sessionId → { text, at }，strip 常驻读取 */
const toasts = new Map();
const TOAST_MS = 8_000;
/** 最近一次服务器下发的原始错误全文（详情展示读它，不自造分类） */
let lastServerError = '';
/** 由原始错误得出的结论（如「余额不足」），长条只播这一句 */
let lastErrorKind = '';
/**
 * 记录一次失败：原文与结论一起存。
 * 结论来自 explain()，它只看服务器下发的 code 与文案；原文留着给面板看细节。
 */
function setLastError(status, raw) {
  lastServerError = String(raw ?? '').trim();
  lastErrorKind = lastServerError ? explain(status, lastServerError).kind : '';
}

/**
 * 从服务器下发的原始错误里提取可读信息，直接显示服务器原话，不翻译、不分类。
 * 兼容：裸 JSON / "429: {...}" 前缀 / message 里嵌套 JSON / 非 JSON 纯文本。
 */
function extractErrorInfo(raw, maxLen = 30) {
  let t = String(raw ?? '').trim();
  if (!t) return '';
  // 剥掉 "429: " 这类 HTTP 前缀：数字错误码不进长条
  const pref = t.match(/^\s*\d{3}\s*:\s*(.*)$/s);
  if (pref) t = pref[1].trim();
  let msg = '', code = '';
  try {
    const o = JSON.parse(t);
    code = o.code ?? o.type ?? o.error?.code ?? o.error?.type ?? '';
    msg = o.message ?? o.error?.message ?? o.error_description ?? o.msg ?? '';
    // message 里还可能套一层 JSON 字符串
    if (typeof msg === 'string' && msg.trim().startsWith('{')) {
      try { const m2 = JSON.parse(msg); msg = m2.message ?? msg; code = code || (m2.code ?? m2.type ?? ''); } catch {}
    }
  } catch {
    // 存进 state 的错误常被截断（reason 只留 160 字），JSON 解析不了：
    // 按字段正则取 message，绝不把 "code":" 这类结构噪音当原因
    const m = t.match(/"message"\s*:\s*"((?:[^"\\]|\\.)*)"/)
      || t.match(/"message"\s*:\s*"([\s\S]*)$/);   // 消息被截断、没有收尾引号时取到末尾
    if (m) msg = m[1].replace(/\\"/g, '"').replace(/\\n/g, ' ');
    const c = t.match(/"(?:code|type|error_code)"\s*:\s*"([^"\\]+)"/);
    if (c) code = c[1];
    if (!msg) msg = t.replace(/^[{\[]+|[}\]]+$/g, '').replace(/"[a-z_]+"\s*:\s*/gi, '').replace(/[{}\[\]]/g, ' ');
  }
  let out = String(msg ?? '').trim()
    .replace(/https?:\/\/\S+/g, '')   // 链接占位置，长条放不下
    .replace(/^【[^】]{1,8}】/, '')      // 剥掉渠道自称前缀（方括号包的名号），留业务信息
    .replace(/\s+/g, ' ').trim();
  // 纯数字错误码（402 / 429 …）不当原因显示，宁可留空交给调用方兜底
  if (!out && code && !/^\d{3,}$/.test(String(code))) out = String(code);
  return out.slice(0, maxLen);
}

/**
 * 从服务器原文里抓中文关键短语：中文渠道的报错本身就是人话（"积分不足"），
 * 直接用它的原话比任何分类都准；抓不到（英文报错）才退回内部判定。
 */
function chineseKey(raw, max = 12) {
  const t = String(raw ?? '')
    .replace(/https?:\/\/\S+/g, ' ')
    .replace(/^【[^】]{1,8}】/, '')
    .replace(/[{}"\\]/g, ' ');
  // 只取第一段连续汉字（遇到标点、括号、数字、英文就断开），拿到就是一句完整的人话
  const m = t.match(/[\u4e00-\u9fa5]{2,20}/);
  if (!m) return '';
  const out = m[0].trim();
  return out.length >= 3 ? out.slice(0, max) : '';
}

// ---------------------------------------------------------------- 长条显示
// 状态条超过 24 字符就看不到，所以 24 是硬上限；超长才轮播，名字每次渲染时实时读。
const STRIP_MAX = 24;
const SCROLL_MS = 1_000;

/** 截尾保留前半（渠道名用：开头更能认人） */
function shortenHead(s, n) {
  const t = String(s ?? '');
  if (n <= 0) return '';
  return t.length <= n ? t : t.slice(0, Math.max(1, n - 1)) + '…';
}
/** 截头保留后半（模型名用：末尾通常更能区分） */
function shortenTail(s, n) {
  const t = String(s ?? '');
  if (n <= 0) return '';
  return t.length <= n ? t : '…' + t.slice(-(Math.max(1, n - 1)));
}

/** 统一时间显示：12 小时制，如 12:00 AM / 06:21 PM */
function formatTime(ts) {
  if (!ts) return '';
  const d = new Date(ts);
  if (Number.isNaN(d.getTime())) return '';
  const h24 = d.getHours();
  const h = h24 % 12 === 0 ? 12 : h24 % 12;
  const m = String(d.getMinutes()).padStart(2, '0');
  return `${String(h).padStart(2, '0')}:${m} ${h24 < 12 ? 'AM' : 'PM'}`;
}

/** 取一段错误里最适合显示的信息：优先服务器 message，其次兜底文案 */
function errorTag(raw, fallback) {
  return extractErrorInfo(raw) || fallback || '';
}

/** 参数/请求本身有问题：换渠道也没用，不切 */
function isParamError(status, text) {
  return status === 400 || status === 422
    || /invalid[_ ]?request|invalid[_ ]?param|bad[_ ]?request|参数(错误|无效|不合法)/i.test(String(text ?? ''));
}

/** 安全序列化：上游 detail 可能带循环引用，直接 stringify 会抛 TypeError 击穿调用方 */
function safeJson(v) {
  if (v === undefined || v === null) return '';
  try { return JSON.stringify(v); }
  catch { try { return String(v); } catch { return ''; } }
}

/** 长条整句：结论 + 实时渠道名；放得下就静态，放不下交给 scrollWindow 轮播 */
function fullToast(rec) {
  if (!rec) return '';
  if (!rec.provider) return String(rec.text ?? '');
  const why = String(rec.reason ?? '').trim();
  const sameChannel = !!(rec.sameChannel && rec.model);
  const label = sameChannel ? '换模型 → ' : '已切换 → ';
  const target = sameChannel ? rec.model : labelOf(rec.provider);
  const head = why ? `${why} · ` : '';
  const room = STRIP_MAX - head.length - label.length;
  // 一屏内放得下就整句静态显示（名字按剩余空间截，不靠滚动）
  if (room >= 3) {
    const name = sameChannel ? shortenTail(target, room) : shortenHead(target, room);
    return `${head}${label}${name}`;
  }
  // 结论本身太长：结论让位，先保住目标名
  const room2 = Math.max(3, STRIP_MAX - label.length - 2);
  return `${shortenHead(why, room2)} ${label}${sameChannel ? shortenTail(target, 3) : shortenHead(target, 3)}`.slice(0, STRIP_MAX);
}

/** 长条轮播：≤24 字一帧不动；>24 字每拍前进四分之一屏，到末尾回到开头 */
function scrollWindow(text, tick) {
  const t = String(text ?? '');
  if (t.length <= STRIP_MAX) return t;
  const step = Math.max(1, Math.floor(STRIP_MAX / 4));   // 每次前进四分之一屏，滚动感更连贯
  const maxStart = t.length - STRIP_MAX;
  const pages = Math.ceil(maxStart / step);              // 到末尾为止一共有几屏
  const start = Math.min(maxStart, (Math.max(0, tick) % (pages + 1)) * step);
  return t.slice(start, start + STRIP_MAX);
}

/** 长条静态一屏文本 */
function toastText(rec) {
  return scrollWindow(fullToast(rec), 0).slice(0, STRIP_MAX);
}

/** 面板与状态条在这里登记自己的推送函数，切换/摘除/恢复时主动推一次 */
const uiRefreshers = new Set();
function refreshUi() {
  for (const fn of [...uiRefreshers]) { try { fn(); } catch { /* 面板已关闭等情况忽略 */ } }
}

/** 长条播一条：只存事实（渠道/模型/原因），名字与文案在渲染时实时生成 */
function showToast(sid, payload) {
  if (!sid) return;
  const rec = typeof payload === 'string' ? { text: String(payload) } : payload;
  toasts.set(String(sid), { ...rec, at: Date.now() });
  refreshUi();
  setTimeout(() => {
    const cur = toasts.get(String(sid));
    if (cur && Date.now() - cur.at >= TOAST_MS) { toasts.delete(String(sid)); refreshUi(); }
  }, TOAST_MS + 50);
}

/**
 * 把会话的 model/selection 改成实际服务渠道。
 * App 的模型选择器与输入框胶囊据此实时跟随（会话投影 modelSelection.next）。
 * 只在「实际渠道 ≠ 用户原本选择」时写，避免无谓事件；写失败按 150/300ms 重试两次。
 */
function reflectSelection(options, cand) {
  const sid = options?.sessionId;
  if (!sid) { log('[reflect] 请求里没有 sessionId，跳过回写'); return; }
  const same = cand.provider === options.provider && modelKey(cand.model) === modelKey(options.model);
  served.set(String(sid), { provider: cand.provider, model: cand.model, label: labelOf(cand.provider), at: Date.now() });
  refreshUi(); // 面板立刻显示真实渠道，不等轮询
  if (same) return;

  // 长条：显示简化结论（余额不足/今日额度用完/密钥失效…），不播服务器原文长句
  const why = lastErrorKind || chineseKey(lastServerError) || extractErrorInfo(lastServerError, 20);
  showToast(sid, {
    provider: cand.provider,
    model: cand.model,
    reason: why,
    sameChannel: cand.provider === options.provider,
  });

  // 只回写实际服务渠道；引擎看到 model/selection 变化会自己生成 [model changed: ...]
  const payload = { provider: cand.provider, model: cand.model };
  if (options.reasoningEffort !== undefined) payload.reasoningEffort = options.reasoningEffort;

  const write = (attempt) => {
    let sessions = null, session = null;
    try { sessions = sessionsService(); session = sessions?.get?.(sid) ?? null; }
    catch (e) { log(`[reflect] 取会话异常（第 ${attempt + 1} 次）: ${e?.message ?? e}`); }
    if (!session || typeof session.append !== 'function') {
      log(`[reflect] 拿不到会话 ${sid}（sessions ${sessions ? '在' : '缺失'}），第 ${attempt + 1} 次`);
      if (attempt < 2) setTimeout(() => write(attempt + 1), 150 * (attempt + 1));
      return;
    }
    try {
      session.append('model/selection', payload);
      log(`[reflect] 会话选中项 → ${labelOf(cand.provider)} / ${cand.model}（实际服务渠道）`);
    } catch (e) {
      log(`[reflect] 回写失败（第 ${attempt + 1} 次）: ${e?.message ?? e}`);
      if (attempt < 2) setTimeout(() => write(attempt + 1), 150 * (attempt + 1));
    }
  };
  write(0);
}

const FIRST_BYTE_MS = 45_000;
const TOTAL_BUDGET_MS = 150_000;
const NET_COOLDOWN_MS = 5 * 60_000;
const POOL_TEMP_COOLDOWN_MS = 30_000;   // 临时失败（限流/并发/过载/网络）的短冷却：30 秒内不再重撞，到期自动回池
const AUTO_PROBE_MS = 6 * 3600_000;      // 非每日额度的自动重试间隔
// 每日额度类（签到）探测失败后的复查间隔。
// 原先是直接排到下个 0 点，但这类渠道的额度往往要用户去网站**签到**才到账，
// 0 点那一刻探测必然失败（还没签），于是一整天都不再试，签到后也回不了池。
// 改成每 30 分钟轻探一次：签到后最多等半小时自动回池；探测本身是最小请求，成本极低。
const DAILY_RETRY_MS = 30 * 60_000;
const MODEL_COOLDOWN_MS = 6 * 3600_000;
const ACCOUNT_PID = 'deepseek-account';  // 引擎内置 DeepSeek Account（账号页余额那条渠道）
const BALANCE_TTL_MS = 5 * 60_000;       // 余额查询缓存：别每次请求都打账号接口
const BALANCE_RECHECK_MS = 10 * 60_000;  // 余额≤0 摘除后的复查间隔（充值后自动回池）

// ---------------------------------------------------------------- 渠道清单（只读）

/**
 * 拿引擎自带的 YAML 解析器（`yaml` 包）。
 * 走 createRequire 从引擎入口解析，插件目录自己不必装依赖；拿不到就返回 null，
 * 调用方回退 python3。实测同两份配置：python3 每次 fork 约 206ms，JS 解析约 46ms。
 * python3 那条路保留——换机器 / 引擎不带该包时仍然能工作。
 */
let _yamlParser
function yamlParser() {
  if (_yamlParser !== undefined) return _yamlParser
  const tries = []
  try { tries.push(process.argv[1]) } catch {}
  try { tries.push(import.meta.url) } catch {}
  try { tries.push('/opt/dsh/node_modules/@deepseek-ai/dsh/lib/bin.js') } catch {}
  for (const base of tries) {
    if (!base) continue
    try {
      const req = createRequire(base)
      const mod = req('yaml')
      if (mod && typeof mod.parse === 'function') { _yamlParser = mod; return _yamlParser }
    } catch {}
  }
  _yamlParser = null
  return null
}

function parseYaml(text) {
  const y = yamlParser()
  if (y) {
    try { return y.parse(text) } catch { /* 解析失败回退 python3，语义以 PyYAML 为准 */ }
  }
  return JSON.parse(execFileSync('python3', [
    '-c', 'import yaml,json,sys;print(json.dumps(yaml.safe_load(sys.stdin.read()),default=str))',
  ], { input: text, encoding: 'utf8', maxBuffer: 16 * 1024 * 1024 }));
}

/**
 * 一次进程解析两份 YAML（profile patch + credentials）。
 * 原来各 fork 一次 python3：启动与每次配置变更都要付两遍进程冷启动（实测 147ms → 约 95ms）。
 * 任一文件读不到就按原语义回退空值，行为与两次独立解析一致。
 */
function parseYamlPair(a, b) {
  // 优先用引擎自带的 yaml 包：省掉每次 206ms 的 python3 冷启动（实测 206ms → 46ms）。
  const y = yamlParser()
  if (y) {
    try { return [y.parse(a), y.parse(b)] } catch { /* 回退 python3 */ }
  }
  // 两份内容用换行分隔符拼成一个 stdin 流：argv 有长度上限（实测 1.7MB 就 E2BIG），
  // stdin 没有；分隔符取不会出现在 YAML 里的 NUL。
  const out = execFileSync('python3', [
    '-c', 'import yaml,json,sys\nraw=sys.stdin.buffer.read().decode("utf-8","replace")\na,b=raw.split(chr(0),1)\nprint(json.dumps([yaml.safe_load(a),yaml.safe_load(b)],default=str))',
  ], { input: a + '\0' + b, encoding: 'utf8', maxBuffer: 32 * 1024 * 1024 });
  return JSON.parse(out);
}

function loadProviders() {
  let patch, refs = {};
  try {
    let textA = '', textB = '';
    try { textA = fs.readFileSync(PATCH_PATH, 'utf8'); } catch { return {}; }
    try { textB = fs.readFileSync(CREDS_PATH, 'utf8'); } catch { textB = ''; }
    let pair;
    try { pair = parseYamlPair(textA, textB); }
    catch { patch = parseYaml(textA); try { refs = parseYaml(textB)?.refs ?? {}; } catch { refs = {}; } }
    if (pair) { patch = pair[0]; try { refs = pair[1]?.refs ?? {}; } catch { refs = {}; } }
  } catch { return {}; }
  const entry = (Array.isArray(patch) ? patch : []).find((x) => x?.id === 'llm-pi-ai');
  const providers = entry?.config?.providers ?? {};
  const out = {};
  for (const [id, p] of Object.entries(providers)) {
    if (!p || typeof p !== 'object') continue;
    if (p.api && p.api !== 'openai-completions') continue;
    const models = (p.models ?? []).map((m) => (typeof m === 'string' ? m : m?.id)).filter(Boolean);
    out[id] = {
      provider: id,
      label: String(p.displayName ?? id).replace(/\u200b/g, ''),
      baseUrl: p.baseURL,
      apiKey: p.apiKeyEnv ? refs[p.apiKeyEnv] : undefined,
      models: models.length ? models : ['*'],
    };
  }
  return out;
}

let PROVIDERS = {};
let providersVersion = 0;   // PROVIDERS 被替换时递增，buildPool 缓存据此失效
let ENGINE_IDS = null;      // 引擎渠道清单缓存（syncProviders 时刷新）
let providersMtime = 0;
function syncProviders(force = false) {
  try {
    // 配置文件只在 mtime 变化时重解析（要跑 python3 解 yaml，别每次轮询都做）
    const mt = fs.statSync(PATCH_PATH).mtimeMs;
    if (force || mt !== providersMtime || !Object.keys(PROVIDERS).length) {
      PROVIDERS = loadProviders();
      providersMtime = mt;
      providersVersion++;
    }
  } catch (e) { log('[providers] 载入失败:', e?.message ?? e); }
  // 名字每次刷新都问引擎：别人机器上就是他自己起的名字，改名立即生效
  const names = engineNames();
  ENGINE_IDS = names ? new Set(names.keys()) : null;   // 渠道池判定用同一份清单
  if (!names) return;

  for (const [id, n] of names) {
    const p = PROVIDERS[id];
    // 引擎新增的渠道要进候选池，所以这里是内容变化，缓存必须失效；
    // 单纯改名字不影响 buildPool 结果（它只按 id + 模型名选），不必失效。
    if (!p) { PROVIDERS[id] = { provider: id, label: n, models: ['*'], liveOnly: true }; providersVersion++; continue; }
    if (p.label !== n) { p.label = n; p.labelFromEngine = true; }
  }
}

/**
 * 池渠道的模型清单：**发消息那一刻**才向引擎要，数量就是引擎实际返回的数量。
 * 启动时引擎可能还没就绪，提前拉只会拿到空，正是之前误报「模型都不可用」的原因。
 */
async function ensurePoolModels(pid) {
  const p = providerOf(pid);
  if (!p) return [];
  const cur = (p.models ?? []).filter((m) => m && m !== '*');
  if (cur.length) return cur;
  const llm = llmService();
  if (!llm || typeof llm.listModels !== 'function') {
    log(`[models] ${labelOf(pid)} 引擎没有 listModels，拿不到清单`);
    return [];
  }
  try {
    const list = await llm.listModels(pid);
    const ms = (list ?? []).map((m) => m?.id ?? m?.name).filter(Boolean);
    if (ms.length) { p.models = ms; log(`[models] ${labelOf(pid)} 本次请求读到 ${ms.length} 个模型`); }
    else log(`[models] ${labelOf(pid)} 本次请求没有返回模型`);
    return ms;
  } catch (e) {
    log(`[models] ${labelOf(pid)} 本次请求读取失败: ${e?.message ?? e}`);
    return [];
  }
}

/** 显示名：引擎最新值 → 配置值 → id */
const labelOf = (id) => PROVIDERS[id]?.label || id;
syncProviders(true);

const providerOf = (id) => PROVIDERS[id];

// ---------------------------------------------------------------- 模型名归一化

// 模型名归一化结果缓存：relate / sameModel / exactModel 会反复拿同一批模型名调它，
// 每次都要走两趟正则（buildPool 单次曾因此要 1.6ms）。模型名总数就几十个，缓存命中率接近 100%。
const modelKeyCache = new Map();
function modelKey(n) {
  const s = String(n ?? '');
  const hit = modelKeyCache.get(s);
  if (hit !== undefined) return hit;
  const v = s.toLowerCase().replace(/^[^/]+\//, '').replace(/[^a-z0-9]/g, '').trim();
  // 上限保护：正常用不到，防止极端情况下模型名爆炸把内存占住
  if (modelKeyCache.size > 2000) modelKeyCache.clear();
  modelKeyCache.set(s, v);
  return v;
}


/**
 * 同一个模型的不同叫法：只认「纯数字快照尾段」为同族
 * （带纯数字快照号后缀的算同族；-mini/-pro/-free 这类语义后缀不算）。
 * 摘除记录按渠道存的是带快照号的名字，请求侧可能不带，不比对就会反复撞同一渠道。
 */
function sameModel(a, b) {
  const ka = modelKey(a), kb = modelKey(b);
  if (!ka || !kb) return false;
  if (ka === kb) return true;
  const [lo, hi] = ka.length <= kb.length ? [ka, kb] : [kb, ka];
  if (!hi.startsWith(lo)) return false;
  return /^\d{4,8}$/.test(hi.slice(lo.length));
}

/** 只是名字相同（不含快照号同族） */
const exactModel = (a, b) => {
  const ka = modelKey(a), kb = modelKey(b);
  return !!ka && ka === kb;
};

/**
 * 模型关系分档：0=同名 / 1=快照号同族 / 2=同厂牌 / 3=无关。
 * 同厂牌从原始模型名取第一段（deepseek-r2 / deepseek-v4 → deepseek）；
 * modelKey 已剥连字符，不能拿它 split；中文名提不出字母 → 不算同厂牌。
 */
function relate(a, b) {
  const ka = modelKey(a), kb = modelKey(b);
  if (!ka || !kb) return 3;
  if (ka === kb) return 0;
  const [lo, hi] = ka.length <= kb.length ? [ka, kb] : [kb, ka];
  if (hi.startsWith(lo + '-') && /^\d{4,8}$/.test(hi.slice(lo.length + 1))) return 1; // 快照号同族
  const fa = (String(a ?? '').split('/').pop().split('-')[0] ?? '').replace(/[^a-z]/gi, '').toLowerCase();
  const fb = (String(b ?? '').split('/').pop().split('-')[0] ?? '').replace(/[^a-z]/gi, '').toLowerCase();
  if (fa && fa === fb) return 2;   // 同厂牌（层④由 sameFamily 开关控制）
  return 3;
}

const providerHasModel = (pid, model) => {
  const p = providerOf(pid);
  if (!p) return false;
  if (!p.models || p.models.includes('*')) return true;
  return p.models.some((m) => sameModel(m, model));
};

/**
 * 免费模型判定：池内优先切免费模型。
 *
 * 引擎的 listModels 不返回价格字段（只有 id/name/inputModalities），
 * 所以「免费」只能从两个可靠信号判断：
 *   ① 模型名带免费标记：`-free` / `:free` / `_free` 结尾，或名字里含 `free` 标记段；
 *   ② 命中本机免费池清单（our-free-model/catalog.json 的 entries + kiloRows id）。
 * 两者都不命中 → 按普通模型处理，不猜。
 *
 * 免费池清单按 mtime 缓存，改了清单立即生效，不用重启。
 */
const FREE_CATALOG_PATH = path.join(DSH_HOME, 'our-free-model', 'catalog.json');
let freeCatalogCache = { at: -1, ids: new Set() };
function freeCatalogIds() {
  try {
    const mt = fs.statSync(FREE_CATALOG_PATH).mtimeMs;
    if (mt !== freeCatalogCache.at) {
      const c = JSON.parse(fs.readFileSync(FREE_CATALOG_PATH, 'utf8')) || {};
      const ids = new Set();
      for (const e of c.entries ?? []) if (e) ids.add(String(e));
      for (const r of c.kiloRows ?? []) if (r?.id) ids.add(String(r.id));
      freeCatalogCache = { at: mt, ids };
    }
  } catch { /* 没有清单就只用名字标记 */ }
  return freeCatalogCache.ids;
}

/** 模型名里的免费标记（不查外部清单，纯名字判定） */
const FREE_NAME_RE = /(?:^|[-_/:])free(?:$|[-_/:])|free\b/i;

/**
 * 该模型是不是免费的。
 * @param {string} model 模型名
 * @param {string} [provider] 渠道 id（可选，仅用于日志）
 */
function isFreeModel(model, provider) {
  const m = String(model ?? '').trim();
  if (!m) return false;
  // 清单命中优先（精确匹配 id，去掉 vendor/ 前缀后再比一次）
  const ids = freeCatalogIds();
  if (ids.size) {
    if (ids.has(m)) return true;
    const bare = m.includes('/') ? m.split('/').pop() : m;
    if (ids.has(bare)) return true;
  }
  // 名字带 free 标记
  if (FREE_NAME_RE.test(m)) return true;
  return false;
}

/**
 * 池内模型的尝试顺序：**免费 → 同名 → 其它**。
 *
 * 规则：
 *   ① 免费模型排最前（不花额度，先烧免费的）；
 *   ② 同名模型（relate=0，名字完全一致）次之——能力对齐当前请求；
 *   ③ 同族（快照号同族）再次；
 *   ④ 其余按清单原序垫底。
 * 同一档内保持清单原序，不打乱上游给的顺序。
 *
 * @param {string[]} models 池的模型清单
 * @param {string} fromModel 当前请求的模型（用于判同名/同族）
 */
function orderPoolModels(models, fromModel) {
  const tier = (m) => {
    if (isFreeModel(m)) return 0;                 // 免费优先
    if (exactModel(m, fromModel)) return 1;        // 同名次之
    if (relate(m, fromModel) === 1) return 2;      // 快照号同族
    return 3;
  };
  return models
    .map((m, i) => ({ m, i, t: tier(m) }))
    .sort((a, b) => (a.t - b.t) || (a.i - b.i))
    .map((x) => x.m);
}

/** 在该渠道里找到它自己认识的那个模型名 */
const modelNameFor = (pid, model) => {
  const p = providerOf(pid);
  if (!p || !p.models || p.models.includes('*')) return model;
  if (p.models.includes(model)) return model;
  const hit = p.models.find((m) => sameModel(m, model));
  return hit ?? model;
};

// ---------------------------------------------------------------- 模型分组

/**
 * 把全渠道的模型按「同名/同族」聚成组，供面板展示；人工合并/拆分写回 user 段覆盖。
 * 生成规则与切换的 sameModel 完全一致：只认纯数字快照尾段为同族，
 * 不带任何具体模型名表——换别人的机器也一样能用。
 */
const readGroups = () => {
  try { return JSON.parse(fs.readFileSync(GROUPS_PATH, 'utf8')) || { auto: {}, user: {} }; }
  catch { return { auto: {}, user: {} }; }
};
let lastGroupsJson = '';
function writeGroups() {
  const auto = {};
  const seen = new Set();
  for (const p of Object.values(PROVIDERS)) {
    for (const m of (p.models ?? []).filter((x) => x && x !== '*')) {
      if (seen.has(m)) continue;
      seen.add(m);
      // 找已有组：exact 或同族都算一组
      let key = '';
      for (const k of Object.keys(auto)) {
        if (auto[k].some((mm) => sameModel(mm, m))) { key = k; break; }
      }
      if (!key) key = modelKey(m);
      if (!auto[key]) auto[key] = [];
      auto[key].push(m);
    }
  }
  const out = {};
  for (const [k, v] of Object.entries(auto)) out[k] = [...v].sort();
  const prev = readGroups();
  const payload = { auto: out, user: prev?.user ?? {} };
  const json = JSON.stringify(payload);
  // 文件还不存在时不能走缓存早退：首次写盘必须成功，否则面板永远读不到
  let exists = true;
  try { fs.statSync(GROUPS_PATH); } catch { exists = false; }
  if (json === lastGroupsJson && exists) return;
  lastGroupsJson = json;
  try { fs.writeFileSync(GROUPS_PATH, JSON.stringify(payload, null, 2)); } catch (e) { log('[groups] 写盘失败:', e?.message ?? e); }
}
// 不在模块加载时预跑：那时 PROVIDERS 还是空表，算出来的分组是空的，
// 白跑一遍还要写盘。引擎渠道注入后（apply 里 inject llm）会真正刷一次。

// ---------------------------------------------------------------- 失败判定

const QUOTA_NOUNS = [
  '余额', '额度', '配额', '积分', '魔粒', '点数', '金币', '钻石', '元宝', '银币', '硬币',
  '能量', '算力', '次数', '用量', '金额', '资费', '套餐', '流量', '体验金', '代金券',
  '赠币', '赠金', '星豆', '积分点', '积点', '可用额度', '剩余额度',
  '免费额度', '签到额度', '赠送额度', '体验额度', '试用额度', '每日额度', '每月额度',
  '免费次数', '签到次数', '今日额度', '今日次数', '本月额度', '本月次数',
  '调用次数', '请求次数', '今日用量', '本月用量', '可用次数', '剩余次数',
  'quota', 'balance', 'credit', 'credits', 'points', 'funds', 'budget',
  'allowance', 'tokens', 'free tier', 'free quota', 'daily limit', 'monthly limit',
  'usage limit', 'spend limit',
];
const DEPLETED_WORDS = [
  '不足', '不够', '用完', '用尽', '用光', '耗尽', '已尽', '为0', '为零', '已空', '已清零',
  '扣完', '扣光', '扣尽', '超出', '超限', '超了', '超额', '达上限', '达上限值', '达到上限',
  '达到限额', '已达上限', '已到上限', '已达限额', '已用完', '已用尽', '已用光', '已耗尽',
  '不够扣', '欠费', '请充值', '请续费', '请签到', '已领取完', '已领完', '领取上限',
  'insufficient', 'exhausted', 'depleted', 'exceeded', 'reached', 'used up',
  'run out', 'ran out', 'not enough', 'need to recharge', 'top up', 'top-up',
  'over limit', 'limit reached', 'usage limit reached',
];
const STRONG_NOUNS = [
  '余额', '额度', '配额', '积分', '魔粒', '点数', '金币', '钻石', '元宝', '银币', '硬币',
  '能量', '算力', '金额', '套餐', '体验金', '赠币', '赠金', '星豆', '积点',
  '免费额度', '签到额度', '赠送额度', '体验额度', '试用额度', '剩余额度', '可用额度',
  'quota', 'balance', 'credit', 'credits', 'points', 'funds', 'budget', 'tokens',
];
const NON_QUOTA = [
  /rate[\s_-]*limit/i, /too[\s_-]*many[\s_-]*requests/i, /请求过于频繁/,
  /并发(数)?(超限|上限)/, /temporarily[\s_-]*(unavailable|busy)/i,
  /server[\s_-]*(busy|overloaded)/i, /服务(繁忙|暂时不可用)/,
];
/** 每日额度类的措辞：这类会自动恢复，按"次日 0 点探测回池"处理 */
const DAILY_WORDS = [
  /今日/, /今天/, /当天/, /每日/, /每天/, /明日/, /明天/, /次日/, /下一日/,
  /签到/, /打卡/, /领取/, /免费次数/, /免费额度/, /赠送额度/,
  /重置/, /刷新/, /恢复额度/, /额度.*恢复/,
  /0\s*点/, /零点/, /零点整/, /00:00/, /24:00/,
  /daily/i, /today/i, /tomorrow/i, /reset/i, /refill/i, /renew/i, /restore/i, /next day/i,
];

function textHas(text, list) {
  const lower = String(text ?? '').toLowerCase();
  return list.some((w) => lower.includes(String(w).toLowerCase()));
}

function isQuotaText(text) {
  const raw = String(text ?? '');
  if (!raw) return false;
  const nonQuota = NON_QUOTA.some((re) => re.test(raw));
  if (nonQuota) return textHas(raw, STRONG_NOUNS) && textHas(raw, DEPLETED_WORDS);
  return textHas(raw, QUOTA_NOUNS) && textHas(raw, DEPLETED_WORDS);
}
const isDailyText = (t) => DAILY_WORDS.some((re) => re.test(String(t ?? '')));
const isAuthText = (t) => /invalid[_\s]*api[_\s]*key|api[_\s]*key[_\s]*invalid|密钥无效|无效的?api|令牌无效|未授权|unauthorized/i.test(String(t ?? ''));
const isContentText = (t) => /sensitive content|content (policy|filter|moderation)|审查|敏感内容|违规内容|risk (control|intercept)/i.test(String(t ?? ''));
const isModelMissingText = (t) => /model[_\s]not[_\s]*found|no available channel for model|does not exist|not a valid model|unknown model|模型暂不可用|模型不存在|model_unavailable/i.test(String(t ?? ''));

/**
 * 从上游错误体里抽取核心 code / type（不去猜文案）。
 * 兼容 {"code":"xxx"} / {"type":"xxx"} / {"error":{"code":...}} / 顶层的 code 字符串。
 */
function errorCodes(raw) {
  const t = String(raw ?? '');
  const out = new Set();
  // JSON 里的 "code"/"type" 字符串值（含数字 code）
  for (const m of t.matchAll(/"(?:code|type|error_code|errcode)"\s*:\s*"([^"]+)"/gi)) out.add(m[1].toLowerCase());
  for (const m of t.matchAll(/"(?:code|errcode)"\s*:\s*(\d+)/g)) out.add(m[1]);
  // 上游直接把 "insufficient_balance" 之类塞进 message 的情况
  for (const m of t.matchAll(/\b(insufficient_\w+|content_check_\w+|model_not_found|invalid_api_key|rate_limit_\w+|quota_exceeded|billing_hard_limit_reached)\b/gi)) out.add(m[1].toLowerCase());
  return out;
}

/**
 * 核心 code 只用来判断“这属于额度大类吗”，不决定细分文案。
 * 因为同一个 code（如 insufficient_balance）在不同平台既可能是积分也可能是真余额，
 * 细分必须看各家自己的文案，才对别人的渠道也通用。
 */
function isQuotaCode(codes) {
  return [...codes].some((c) => /insufficient|quota|balance|funds?|credit|billing|payment|limit|consum|token/i.test(c));
}

/**
 * 额度类细分：完全看上游文案，不依赖任何平台专属 code。
 * 顺序：今日/每日 > 积分/点数 > 余额/充值 > 通用额度耗尽。
 */

// ---------------------------------------------------------------- 余额判定（单一规则源）
function quotaKind(raw) {
  const t = String(raw ?? '');
  // 每日/免费次数：次日可恢复
  if (/今日|今天|当天|每日|每天|明日|明天|次日|签到|打卡|领取|免费次数|免费点数|免费额度|重置|刷新|0\s*点|零点|00:00|daily|today|tomorrow|reset|refill|day limit/i.test(t)) return '今日额度用完';
  // 平台虚拟币：积分 / 点数 / 魔粒等
  if (/积分|点数|魔粒|金币|钻石|星豆|积点| credits?\b|points\b/i.test(t)) return '积分不足';
  // 真金白银账户余额
  if (/余额不足|账户余额|余额|充值|续费|购买|insufficient\s*balance|insufficient\s*funds?|top\s*up|recharge|请充值|payment/i.test(t)) return '余额不足';
  return '额度耗尽';
}

/**
 * 判定一次失败该怎么处理。
 * @returns {{action:'switch'|'pass', kind:string, scope:'channel'|'model', policy:'daily'|'sticky'|'cooldown', reason:string}}
 */
// ---------------------------------------------------------------- 通用错误特征
// 只认「错误码 + 文案」两类证据，覆盖各平台各家的写法，不含任何渠道名。
const RE_CONTEXT = /context[_ ]?(length|window)|maximum context|too many tokens|token.{0,12}(exceed|limit)|prompt is too long|input is too long|上下文|超出.{0,4}(长度|上限|最大)/i;
const RE_PARAM = /invalid[_ ]?(request|param|argument)|bad[_ ]?request|unprocessable|参数(错误|无效|不合法)|字段.{0,4}(错误|缺失)/i;
const RE_CONTENT = /content[_ ]?(policy|filter|moderation)|sensitive[_ ]?content|safety[_ ]?(block|filter)|review[_ ]?reject|审核|敏感|违规|涉黄|风险控制|risk[_ ]?control/i;
const RE_MODEL = /model[_ ]?(not[_ ]?found|unavailable|does[_ ]?not[_ ]?exist|invalid)|no available channel for model|未知模型|模型.{0,4}(不存在|不可用|未开通)/i;
const RE_AUTH = /invalid[_ ]?api[_ ]?key|api[_ ]?key[_ ]?(invalid|expired|revoked)|authentication|unauthorized|invalid[_ ]?token|token[_ ]?(expired|invalid)|密钥|令牌|未授权/i;
const RE_ACCOUNT = /account.{0,12}(disabled|suspended|banned|deactivat|locked)|封禁|封号|冻结|停用|已禁用|风控|账户异常/i;
const RE_REGION = /region|geo[_ ]?(block|restrict)|country.{0,10}(not|unsupported)|地区|不支持.{0,6}(地区|区域)|permission[_ ]?denied|not allowed|no permission|无权限|未开通权限|需要\s*GitHub\s*授权|requires?\s*(github\s*)?auth|star.{0,6}仓库/i;
const RE_CONCURRENCY = /concurren|并发|同时(请求|调用)/i;
const RE_RATE = /rate[_ ]?limit|too[_ ]?many[_ ]?requests|throttl|retry[_ ]?after|冷却|请稍后|稍后再试|请求过于频繁|free quota window/i;
const RE_OVERLOAD = /overload|capacity|server[_ ]?(busy|error|unavailable)|upstream[_ ]?(error|connect)|服务(繁忙|过载|不可用)|上游.{0,4}(错误|异常)/i;
const RE_NETWORK = /ECONNREFUSED|ECONNRESET|ETIMEDOUT|ENOTFOUND|EAI_AGAIN|EPIPE|EHOSTUNREACH|ENETUNREACH|getaddrinfo|certificate|CERT_|SSL|TLS|handshake|socket hang up|fetch failed|network|timeout|timed out|连接(失败|超时|被拒)|证书|网络/i;

/**
 * 判定一次失败怎么处理。顺序即优先级，越靠前越需要先排除。
 * @returns {{action:'switch'|'switchTemp'|'pass', kind:string, scope:'channel'|'model', policy:'daily'|'sticky'|'cooldown', reason:string}}
 */
function classify(status, text, _providerLabel) {
  const raw = String(text ?? '');
  const codes = [...errorCodes(raw)];
  const hit = (re) => re.test(raw) || codes.some((c) => re.test(c));
  const mk = (action, kind, scope, policy) => ({ action, kind, scope, policy, reason: raw.slice(0, 160) });

  // ① 换模型、换渠道都解决不了的：原样回给对方
  // 429 是限流语义（上游常回 "insufficient available tokens" 之类），
  // 会被 RE_CONTEXT 的 token.{0,12}(exceed|limit) 误判成上下文超长，这里排除掉。
  if (hit(RE_CONTEXT) && status !== 429) return mk('pass', '上下文超长', 'channel', 'sticky');

  // ② 模型级：内容审查 / 模型不存在 / 不可用 → 只摘模型（原逻辑）
  if (hit(RE_CONTENT)) return mk('switch', '内容审查', 'model', 'cooldown');
  if (hit(RE_MODEL)) return mk('switch', '模型不存在', 'model', 'cooldown');
  // 推理档位不兼容：模型不支持指定档位 → 只切不摘（switchTemp）
  if (/推理档位|reasoning[\s_]*(effort|level)|does not support.*(effort|reasoning)|不支持此推理|不支持.*推理/i.test(raw)) {
    return mk('switchTemp', '推理档位不兼容', 'model', 'cooldown');
  }

  if (hit(RE_PARAM)) return mk('pass', '参数错误', 'channel', 'sticky');

  // ③ 渠道级硬失败：摘整条，等人工处理
  if (hit(RE_ACCOUNT)) return mk('switch', '账号受限', 'channel', 'sticky');
  if (hit(RE_AUTH) || status === 401) return mk('switch', '密钥失效', 'channel', 'sticky');

  // ④ 临时性失败：只换，不摘（过一会儿自己会好）
  if (hit(RE_CONCURRENCY)) return mk('switchTemp', '并发超限', 'channel', 'cooldown');
  if (hit(RE_RATE)) return mk('switchTemp', '限流冷却', 'channel', 'cooldown');
  if (status === 429 || status === 408) return mk('switchTemp', '限流冷却', 'channel', 'cooldown');

  // ⑤ 额度类（细分看文案，见 quotaKind）
  if (isQuotaText(raw) || status === 402 || isQuotaCode(new Set(codes))) {
    const kind = quotaKind(raw);
    // 按上游回复的措辞区分恢复方式，不看站点是谁：
    //   文案里有每日/签到/重置/0 点 → 每天 0 点自动回池
    //   明说充值/续费/购买/余额     → 要人工，按 6 小时自动重试
    //   只说是积分/点数（多为每天赠送的虚拟币）→ 按每天 0 点
    // 只有真·账户余额才要人工充值；积分/点数多数平台每天赠送，按 0 点处理
    const isBalance = /余额|账户余额|insufficient\s*(balance|funds?)/i.test(raw);
    const dailyWording = isDailyText(raw) || kind === '今日额度用完';
    const policy = isBalance && !dailyWording ? 'sticky' : 'daily';
    return { action: 'switch', kind, scope: 'channel', policy, reason: raw.slice(0, 160) };
  }

  // ⑥ 权限/地区（403 常见的另一种含义，放在额度之后，避免把额度误判成权限）
  if (hit(RE_REGION) || status === 403) return mk('switch', '地区受限', 'channel', 'cooldown');

  // ⑦ 上游过载 / 网络抖动
  if (status >= 500 && status <= 599 || hit(RE_OVERLOAD)) return mk('switchTemp', '上游过载', 'channel', 'cooldown');
  if (hit(RE_NETWORK)) return mk('switchTemp', '网络故障', 'channel', 'cooldown');

  // 兜底：4xx 的确定性拒绝（400 参数超限 / 404 空响应等）以前判 pass，
  // 不摘除也不冷却，导致每条新消息都要重撞一遍（实测某渠道 max_tokens、另一渠道 404 各撞 15 次）。
  // 改成只冷却这条「渠道×模型」5 分钟（NET_COOLDOWN_MS），到期自动回池；
  // 5xx 与网络类仍走上面的分支，不误伤。其余未知错误保持 pass 原样回传。
  if (status >= 400 && status <= 499) return mk('switch', '上游拒绝', 'model', 'cooldown');
  return mk('pass', '', 'channel', 'sticky');
}

// ---------------------------------------------------------------- 失败结论（给人看的）

/** 从错误码集合里挑最有代表性的那个，只用于详情展示 */
function primaryCode(codes) {
  const list = [...codes];
  const order = [
    /content_check|sensitive|moderation|content_policy/i,
    /insufficient|quota|balance|credit|billing|funds/i,
    /model_not_found|invalid_model|unknown_model|model_unavailable/i,
    /invalid_api_key|api_key_invalid|unauthorized|authentication/i,
    /rate_limit|too_many|throttl/i,
  ];
  for (const re of order) {
    const hit = list.find((c) => re.test(c));
    if (hit) return hit;
  }
  return list[0] ?? '';
}

/** 服务器常把恢复时间直接写在文案里，原样取出来，不猜 */
function recoveredAt(raw) {
  const t = String(raw ?? '');
  const m = t.match(/(\d{4}[/-]\d{1,2}[/-]\d{1,2}[ T]\d{1,2}:\d{2}(?::\d{2})?)/);
  if (m) return m[1].replace('T', ' ');
  const m2 = t.match(/(\d{1,3}\s*(?:秒|分钟|小时)\s*(?:后|之后))/);
  return m2 ? m2[1].replace(/\s+/g, '') : '';
}

/**
 * 面向用户的失败结论：把 classify 的粗分类细化成一句能直接判断的话。
 * 判定依据只有两样——服务器下发的 code 与文案，不写死任何渠道、不按渠道名猜。
 * @returns {{kind:string, code:string, until:string, action:string, scope:string, policy:string}}
 */
function explain(status, raw) {
  const st = Number(status) || 0;
  const text = String(raw ?? '');
  const v = classify(st, text, '');
  const codes = errorCodes(text);
  let kind = v.kind;

  if (kind === '临时不可用' || !kind) {
    if (st === 429 || /rate[\s_-]*limit|too[\s_-]*many|throttl|冷却|请稍后|稍后重试/i.test(text)) kind = '限流冷却';
    else if (st >= 500) kind = '上游故障';
    else if (st) kind = '上游拒绝';
    else kind = '原因未给出';
  }
  if (kind === '额度耗尽') kind = '额度不足';
  if (kind === '内容审查') kind = '内容审核';
  if (/没有产出内容|no content|empty response/i.test(text)) kind = '上游无内容';
  if (/推理档位|reasoning[\s_]*(effort|level)|does not support.*(effort|reasoning)|不支持此推理/i.test(text)) kind = '推理档位不兼容';
  // 这类不是额度也不是故障，是上游要求先做 GitHub star 授权，逐模型判定即可
  if (/需要\s*GitHub\s*授权|github.*star|star.*仓库|EAC\s*模型|requires?\s*(github\s*)?auth/i.test(text)) kind = '需要授权';
  if (/free\s*quota\s*window|quota window is open/i.test(text)) kind = '额度窗口未开放';

  const until = kind === '限流冷却' ? recoveredAt(text) : '';
  return { kind, code: primaryCode(codes) || (st ? String(st) : ''), until, action: v.action, scope: v.scope, policy: v.policy };
}

// ---------------------------------------------------------------- 摘除状态

let state = {};
try { state = JSON.parse(fs.readFileSync(STATE_PATH, 'utf8')) || {}; } catch { state = {}; }
// 摘除状态版本号：buildPool 结果缓存的失效依据。任何 state 变更最终都会走 saveState，
// 在这里递增最不容易漏（state 改了不落盘的话，重启就丢了，本来也不该存在）。
let stateVersion = 0;
const saveState = () => { stateVersion++; try { fs.writeFileSync(STATE_PATH, JSON.stringify(state, null, 2)); } catch {} checkDeadView(); };

const stateKey = (pid, model) => (model ? `${pid}::${modelKey(model)}` : pid);
const normKey = (pid, model) => stateKey(pid, model);
const oldKey = (pid, model) => stateKey(pid, model);

/** 次日 0 点的时间戳（本地时区） */
function nextMidnight(from = Date.now()) {
  const d = new Date(from);
  d.setHours(24, 0, 5, 0); // 次日 00:00:05，留一点余量
  return d.getTime();
}

function markDead(pid, model, verdict) {
  const now = Date.now();
  // 渠道额度策略覆盖：上游文案骗人时按渠道配置纠正恢复方式
  // （如某渠道回 "insufficient balance" 其实是每日免费额度刷新，没有充值入口）
  const ov = channelCfg()[pid]?.quotaPolicy;
  if ((ov === 'daily' || ov === 'sticky')
    && (verdict.policy === 'daily' || verdict.policy === 'sticky')
    && /余额|积分|额度/.test(String(verdict.kind || ''))) {
    if (verdict.policy !== ov) verdict = { ...verdict, policy: ov };
  }
  // 同一渠道 10 分钟内被审核挡两次以上：不是这条输入的问题，是渠道本身在拒，
  // 升级成整条渠道摘除，别再让用户在同一个渠道上来回撞
  if (verdict.kind === '内容审查') {
    const repeated = Object.values(state).some((v) => v.provider === pid && v.kind === '内容审查' && now - (v.at || 0) < 10 * 60_000);
    if (repeated) { model = null; verdict = { ...verdict, scope: 'channel' }; }
  }
  const key = stateKey(pid, model);
  const prev = state[key] ?? state[pid];
  const rawText = verdict.reasonText ?? verdict.reason ?? '';
  // 结论与错误码都从服务器原文判定，面板直接展示，不用人再猜
  const ex = explain(verdict.status ?? 0, rawText);
  state[key] = {
    provider: pid,
    model: model ?? null,
    kind: verdict.kind,
    cause: ex.kind,
    code: ex.code,
    until: ex.until,
    scope: verdict.scope,
    policy: verdict.policy,
    reason: verdict.reason,
    reasonText: rawText,  // 服务器原始错误，面板展开看细节就靠它
    at: prev?.at ?? now,
    retryAt:
      verdict.shortCooldown ? now + POOL_TEMP_COOLDOWN_MS
        : verdict.policy === 'daily' ? (prev?.retryAt && prev.retryAt > now ? prev.retryAt : nextMidnight(now))
        : verdict.policy === 'cooldown'
          ? (prev?.retryAt && prev.retryAt > now
            ? prev.retryAt   // 已经在冷却中：沿用首次到期时间，不越撞越久
            : now + (verdict.kind === '模型不存在' || verdict.kind === '内容审查' ? MODEL_COOLDOWN_MS : NET_COOLDOWN_MS))
          : now + AUTO_PROBE_MS,   // 余额/key 类：不再永久卡死，6 小时后自动探一次
    probedAt: 0,
  };
  saveState();
  const until = state[key].retryAt ? new Date(state[key].retryAt).toLocaleString() : '需手动恢复';
  log(`[dead] ${labelOf(pid)}${model ? ' × ' + model : ''} ${verdict.kind}（${verdict.policy}）→ ${until}`);

  // 模型池：所有模型都单独试过一遍还不行，才把整条渠道判定为不可用
  if (isModelPool(pid) && model) {
    // 清单还没从引擎读到（只有 * 占位）时不能算「全部试过」，否则会把整条渠道误摘
    const models = (providerOf(pid)?.models ?? []).filter((m) => m && m !== '*');
    const total = models.length;
    if (total >= 2 && deadModelCount(pid) >= total) {
      state[pid] = {
        provider: pid, model: null,
        kind: verdict.kind, cause: `模型全部不可用（${total}/${total}）`,
        code: state[key]?.code ?? '', until: '', scope: 'channel',
        policy: 'cooldown', reason: verdict.reason, reasonText: rawText,
        at: now, retryAt: now + NET_COOLDOWN_MS, probedAt: 0,
      };
      saveState();
      log(`[dead] ${labelOf(pid)} 模型全部试过（${total} 个）→ 整条渠道摘除`);
    }
  }
  refreshUi();
  // 内容审核拦截：立刻用中性内容自检一次，区隔「输入问题」与「渠道问题」
  if (verdict.kind === '内容审查' && model) {
    setTimeout(() => { selfCheckReviewBlock(pid, model, rawText).catch(() => {}); }, 0);
  }
}

/** 当前是否仍处于摘除状态 */
function isDead(pid, model) {
  const now = Date.now();
  const ch = state[pid];
  if (ch) {
    if (ch.policy === 'sticky') return true;
    if (ch.retryAt && now < ch.retryAt) return true;
    return false; // 到期 → 视为可用（daily 到期后由探测决定，探测失败会重新标记）
  }
  const mk = state[stateKey(pid, model)];
  if (mk) {
    if (mk.policy === 'sticky') return true;
    if (mk.retryAt && now < mk.retryAt) return true;
    return false;
  }
  // 同族兜底：摘除记录是 -1017，请求模型没带后缀时也要认出来（否则反复撞同一渠道）
  for (const v of Object.values(state)) {
    if (v.provider !== pid || !v.model) continue;
    if (!sameModel(v.model, model)) continue;
    if (v.policy === 'sticky') return true;
    if (v.retryAt && now < v.retryAt) return true;
  }
  return false;
}

function clearDead(pid, model) {
  let changed = false;
  if (state[pid]) { delete state[pid]; changed = true; }
  const mk = stateKey(pid, model);
  if (model && state[mk]) { delete state[mk]; changed = true; }
  if (changed) { saveState(); refreshUi(); }
}

/**
 * 弹窗可见性的时间态签名：粘性项恒在，冷却项过 retryAt 自动消失。
 * isDead 按 Date.now() 动态判定，到期回池不写盘，所以除 saveState 外还要低频对账。
 */
function deadViewSignature() {
  const now = Date.now();
  const live = [];
  for (const [k, v] of Object.entries(state)) {
    if (!v || typeof v !== 'object') continue;
    if (v.policy === 'sticky' || (v.retryAt && now < v.retryAt)) live.push(k);
  }
  return live.sort().join(',');
}

let lastDeadView = null;
/** 摘除集合变化 → 广播 llm/adapters-updated，让「选择模型」弹窗重取 catalog */
function checkDeadView() {
  let sig;
  try { sig = deadViewSignature(); } catch { return; }
  if (lastDeadView === null) { lastDeadView = sig; return; }
  if (sig === lastDeadView) return;
  lastDeadView = sig;
  broadcastCatalogChanged();
  log(`[view] 弹窗可见渠道集合变化 → 广播 llm/adapters-updated（${sig || '无摘除'}）`);
}

// ---------------------------------------------------------------- 模型链

/** data/chain.json 按 mtime+size 缓存重读：改完立即生效，不用重启引擎（同一秒内改写也认） */
let chainCache = { at: -1, sz: -1, data: [] };
function chainCfg() {
  try {
    const st = fs.statSync(CHAIN_PATH);
    if (st.mtimeMs !== chainCache.at || st.size !== chainCache.sz) {
      const a = JSON.parse(fs.readFileSync(CHAIN_PATH, 'utf8'));
      chainCache = { at: st.mtimeMs, sz: st.size, data: Array.isArray(a) ? a : [] };
    }
  } catch { /* 缺文件用空链 */ }
  return chainCache.data;
}
/** data/routing.json 按 mtime+size 缓存重读（sameFamily 开关） */
let routingCache = { at: -1, sz: -1, data: {} };
function routingCfg() {
  try {
    const st = fs.statSync(ROUTING_PATH);
    if (st.mtimeMs !== routingCache.at || st.size !== routingCache.sz) {
      routingCache = { at: st.mtimeMs, sz: st.size, data: JSON.parse(fs.readFileSync(ROUTING_PATH, 'utf8')) || {} };
    }
  } catch { /* 缺文件用默认 */ }
  return routingCache.data;
}
// 链起点轮换游标：同权重条目按「上次用过的下一个」平滑轮转，不写配置也能轮换
let chainCursor = 0;

/**
 * 链条目按 weight 重排：不写 weight 保持文件里的顺序（语义同 weight=0）。
 * 有显式 weight 时：weight 越大越靠前；同权重内部按（轮换游标偏移 + 文件顺序）轮转。
 * 没有显式 weight 时：返回原顺序，不轮换。
 */
function rankedChain() {
  const chain = chainCfg();
  const hasWeight = chain.some((c) => c && c.weight !== undefined);
  if (!hasWeight) return chain;
  const base = chain.map((c, i) => ({ ...c, _i: i, _w: Number(c.weight) || 0 }));
  const byW = new Map();
  for (const c of base) {
    const k = c._w;
    if (!byW.has(k)) byW.set(k, []);
    byW.get(k).push(c);
  }
  const keys = [...byW.keys()].sort((a, b) => b - a);
  const out = [];
  for (const k of keys) {
    const group = byW.get(k).sort((a, b) => a._i - b._i);
    const off = group.length > 1 ? (chainCursor % group.length) : 0;
    out.push(...group.slice(off).concat(group.slice(0, off)));
  }
  return out;
}

function providerUsable(pid, model) {
  const p = providerOf(pid);
  if (!p) return false;
  // 配置里的渠道必须有 key；引擎/插件注入的渠道没有配置，认证交给引擎
  if (!p.liveOnly && !p.apiKey) return false;
  if (isDead(pid, model)) return false;
  return providerHasModel(pid, model);
}

/**
 * 候选池：原渠道 → 同模型的其它可用渠道 → 链上其它模型的可用渠道。
 * @returns {Array<{provider:string, model:string}>}
 */
/**
 * 模型池渠道：一个渠道里挂多个模型（GitHub 聚合源、批量导入的那种）。
 * 这种渠道里"某个模型不可用"很常见，失败应先换同渠道的下一个模型，
 * 而不是把整条渠道摘掉。只有全部模型都试过才升级成渠道级。
 */
/** data/channels.json 手动覆盖：{ "<provider>": { "pool": true|false, "quotaPolicy": "daily"|"sticky" } }，按 mtime 缓存 */
let channelCfgCache = { at: -1, data: {} };
function channelCfg() {
  try {
    const mt = fs.statSync(CHANNELS_PATH).mtimeMs;
    if (mt !== channelCfgCache.at) {
      channelCfgCache = { at: mt, data: JSON.parse(fs.readFileSync(CHANNELS_PATH, 'utf8')) || {} };
    }
  } catch { /* 没有这个文件就用默认规则 */ }
  return channelCfgCache.data;
}

/**
 * 渠道池的定义：**不在 dsh-go 渠道配置里**的渠道——配置文件里没有、只由引擎或插件注入的。
 * 用户自己写进配置的渠道（包括与官方同名的那些自建渠道）都不算池，正常参与渠道切换。
 * data/channels.json 的 pool 字段可以强制指定。
 */
function isModelPool(pid) {
  const cfg = channelCfg()[pid];
  if (cfg && typeof cfg.pool === 'boolean') return cfg.pool;
  const p = PROVIDERS[pid];
  return !!p && p.liveOnly === true;
}

/** 余额类结论统一口径：巡检记「余额耗尽」，上游 402 文案记「余额不足」，两者同待遇 */
const isBalanceKind = (k) => k === '余额耗尽' || k === '余额不足';

/** 摘除目标：模型池只摘当前模型，普通渠道按 classify 的 scope；余额类是账号级，任何渠道都整条摘 */
function deadTarget(pid, model, verdict) {
  if (isBalanceKind(verdict.kind)) return { model: null, verdict: { ...verdict, scope: 'channel' } };
  const pool = isModelPool(pid);
  return {
    model: (pool || verdict.scope === 'model') ? model : null,
    verdict: pool ? { ...verdict, scope: 'model' } : verdict,
  };
}

/** 该渠道已被单独摘掉的模型数量 */
function deadModelCount(pid) {
  return Object.values(state).filter((v) => v.provider === pid && v.model && v.scope === 'model').length;
}

function buildPoolUncached(fromProvider, fromModel, exclude = null) {
  const pool = [];
  const seen = new Set();
  const push = (pid, model, rank = 0, group = null) => {
    if (!model || model === '*') return;        // 通配占位不是真模型名，别发给上游
    const k = `${pid}::${modelKey(model)}`;
    if (seen.has(k)) return;
    if (!providerUsable(pid, model)) return;
    seen.add(k);
    // group：同组候选必须**整组全失败**才轮到下一组。
    // 池渠道：组 = 池 id（同池的全部模型算一组，池内全挂才切下一个池）。
    // 普通渠道：每个渠道自成一组（保持原有并发竞速语义，互不阻塞）。
    const isPool = isModelPool(pid);
    pool.push({
      provider: pid,
      model: modelNameFor(pid, model),
      rank,
      group: group ?? (isPool ? `pool:${pid}` : `ch:${pid}`),
    });
  };

  const fromIsPool = isModelPool(fromProvider);

  // ① 原渠道原模型（本次刚失败的那条用 exclude 跳过）
  //    普通渠道：原模型原样排最前（用户选的就是它，先试）。
  //    池渠道：原模型并入池内统一排序（免费优先），所以这里不单独推。
  if (fromProvider !== exclude && !fromIsPool) {
    push(fromProvider, fromModel, 0, null);
  }

  // 池渠道：先在本池内按模型清单顺序往下切，**池内全部模型都不通过才切到下一个池**。
  // 本池的模型排在候选最前面（同池优先），本池之外的池排在普通渠道之前——
  // 池↔池互通，池↔普通渠道仍然隔离，两套互不干扰。
  if (fromIsPool) {
    const ms = (providerOf(fromProvider)?.models ?? []).filter((m) => m && m !== '*');
    if (!ms.length) {
      // 模型清单还没从引擎读到：先用当前模型走引擎派发试一次，别直接判死
      push(fromProvider, fromModel, 0, `pool:${fromProvider}`);
      return pool;
    }
    // 池内顺序：**免费模型优先 → 同名模型 → 其它**。
    // 免费先试（不花额度），同名次之（能力对齐），最后才是其它模型。
    // 原模型若在清单里，会被 orderPoolModels 排到对应档位；不在清单里则单独追加。
    const ordered = orderPoolModels(ms, fromModel);
    const inList = ordered.some((m) => exactModel(m, fromModel));
    // 本池全部模型归为一组：池内全挂才切下一个池
    for (const m of ordered) push(fromProvider, m, 1, `pool:${fromProvider}`);
    // 原模型不在引擎给的清单里（清单与请求不一致）：单独补一个，仍在本池组内
    if (!inList && fromProvider !== exclude) {
      push(fromProvider, fromModel, 1, `pool:${fromProvider}`);
    }
  }

  // ② 其它渠道：同名优先 → 快照号同族 → 同厂牌（sameFamily 开启时）→ 其它（用对方自己的模型）
  //    只是排序，名字不同照样能切，不是硬性门槛
  //    池与普通渠道互不干扰：池出发只考虑其它池，普通渠道出发只考虑普通渠道。
  const sameFamily = routingCfg().sameFamily === true;
  const ranked = [];
  const poolTargets = [];        // 其它池的候选（整池一组，最后统一追加，保证组内连续）
  for (const [pid, p] of Object.entries(PROVIDERS)) {
    if (pid === fromProvider) continue;
    // 池↔普通渠道隔离：只跟同类走
    if (isModelPool(pid) !== fromIsPool) continue;
    const ms = (p.models ?? []).filter(Boolean);
    // 池渠道：**整池的全部模型**作为候选（免费 → 同名 → 其它），
    // 该池归为一组：池内全挂才切下一个池。
    if (isModelPool(pid)) {
      if (ms.length && !ms.includes('*')) {
        for (const m of orderPoolModels(ms, fromModel)) poolTargets.push({ pid, model: m });
      } else {
        poolTargets.push({ pid, model: fromModel });
      }
      continue;
    }
    if (!ms.length || ms.includes('*')) { ranked.push({ pid, model: fromModel, rank: 0, order: ranked.length }); continue; }
    const exact = ms.find((m) => exactModel(m, fromModel));
    if (exact) { ranked.push({ pid, model: fromModel, rank: 0, order: ranked.length }); continue; }
    const fam = ms.find((m) => relate(m, fromModel) === 1);
    if (fam) { ranked.push({ pid, model: fam, rank: 1, order: ranked.length }); continue; }
    const brand = sameFamily ? ms.find((m) => relate(m, fromModel) === 2) : undefined;
    if (brand) { ranked.push({ pid, model: brand, rank: 2, order: ranked.length }); continue; }
    ranked.push({ pid, model: ms[0], rank: 3, order: ranked.length });
  }
  ranked.sort((a, b) => (a.rank - b.rank) || (a.order - b.order));

  // 其它池排在普通渠道之前（池出发时）：池↔池优先，池内全挂才轮到下一个池。
  // 同池的模型连续排（组内连续，组屏障才成立），不同池依次成组。
  if (poolTargets.length) {
    let lastPool = null;
    for (const t of poolTargets) {
      if (t.pid !== lastPool) { lastPool = t.pid; }
      push(t.pid, t.model, 0, `pool:${t.pid}`);
    }
  }
  for (const c of ranked) push(c.pid, c.model, c.rank);

  // ③ 链上其它模型；链按 weight 重排（大权重优先，同权重轮换）
  //    同样遵守同类隔离：池出发只用链上的池，普通渠道出发只用链上的普通渠道。
  const rchain = rankedChain();
  const start = rchain.findIndex((c) => sameModel(c.model, fromModel));
  const rest = start >= 0 ? rchain.slice(start + 1) : rchain;
  for (const link of rest) {
    if (!link?.provider || !link?.model) continue;
    if (isModelPool(link.provider) !== fromIsPool) continue;
    // 链上的池模型归入该池的组（组内连续）；普通渠道不带组参数（每渠道自成一组）
    push(link.provider, link.model, 4, isModelPool(link.provider) ? `pool:${link.provider}` : null);
  }
  // 链有显式 weight 时推进轮换游标：下一次同权重条目从下一个开始，别每次都撞同一条
  if (chainCfg().some((c) => c && c.weight !== undefined)) chainCursor += 1;

  return pool;
}

/**
 * 候选池结果缓存：同一渠道 + 同一模型 + 同一跳过项、且摘除状态与渠道表都没变时，
 * 结果完全一致（原实现每次都要遍历全部渠道做同族判定，实测 1.66ms，全在发消息的关键路径上）。
 * 返回副本，调用方改了也不会污染缓存。
 */
const poolCache = new Map();
function buildPool(fromProvider, fromModel, exclude = null) {
  // 链上配了 weight 时不能缓存：原函数每次调用都会推进轮换游标（chainCursor），
  // 缓存命中就跳过那一步，轮换会停在同一批候选上。没用 weight 时没有这个副作用。
  const rotating = chainCfg().some((c) => c && c.weight !== undefined);
  if (rotating) return buildPoolUncached(fromProvider, fromModel, exclude);
  const ck = `${fromProvider}\u0000${fromModel}\u0000${exclude ?? ''}\u0000${stateVersion}\u0000${providersVersion}`;
  const hit = poolCache.get(ck);
  if (hit) return hit.slice();
  const pool = buildPoolUncached(fromProvider, fromModel, exclude);
  if (poolCache.size > 64) poolCache.clear();
  poolCache.set(ck, pool.slice());
  return pool;
}

// ---------------------------------------------------------------- 切换历史

let history = [];
try { const a = JSON.parse(fs.readFileSync(HISTORY_PATH, 'utf8')); history = Array.isArray(a) ? a : []; } catch { history = []; }
function recordSwitch(fromId, toId, reason) {
  // 存 id 不存名字：渠道改名后历史跟着变，不会留死名字
  history.unshift({
    fromId, toId,
    reason: String(reason ?? '').slice(0, 100), at: Date.now(),
  });
  if (history.length > 50) history.length = 50;
  try { fs.writeFileSync(HISTORY_PATH, JSON.stringify(history, null, 2)); } catch {}
  refreshUi();
}

// ---------------------------------------------------------------- 直连上游

const chatUrl = (base) => {
  const b = String(base ?? '').replace(/\/+$/, '');
  return b.endsWith('/v1') ? `${b}/chat/completions` : `${b}/v1/chat/completions`;
};

/**
 * 通过引擎派发：只用于没有 baseUrl/apiKey 的渠道（配置里没有、由引擎或插件注入的）。
 * 插件不碰协议与密钥，交给引擎自己的 adapter。
 */
async function* dispatchChannel(cand, options, joinAc) {
  const llm = llmService();
  if (!llm || typeof llm.adapterStream !== 'function') {
    throw new Error(`渠道 ${labelOf(cand.provider)} 没有直连配置，引擎也不支持派发`);
  }
  if (joinAc?.killed || options.signal?.aborted) throw new Error('race cancelled');
  // 首字超时：引擎派发要是不回数据也不能一直挂着，到点就抛错让上层换下一个模型
  // 竞速落败者不做 abort（嵌套 abort 派发会让 undici 的拒绝逸出成引擎 fatal），
  // 只由调用方打 killed 标记丢弃输出；请求已发出，abort 也省不下额度。
  const ac = new AbortController();
  const onAbort = () => { setTimeout(() => { try { ac.abort(); } catch {} }, 0); };
  options.signal?.addEventListener('abort', onAbort, { once: true });
  let timer = setTimeout(() => { ac.timedOut = true; try { ac.abort(); } catch {} }, FIRST_BYTE_MS);
  try {
    for await (const chunk of llm.adapterStream({ ...options, provider: cand.provider, model: cand.model, signal: ac.signal })) {
      if (timer) { clearTimeout(timer); timer = null; }   // 有数据了，撤掉首字超时
      if (joinAc?.killed) return;                          // 已被判负：安静退场
      yield chunk;
    }
  } finally {
    if (timer) clearTimeout(timer);
    options.signal?.removeEventListener('abort', onAbort);
  }
}

/**
 * 直连一个渠道，产出引擎 chunk。
 * 首字（正文）之前失败会抛错，调用方据此换下一个渠道。
 */
async function* streamChannel(cand, options, shared, joinAc) {
  const p = providerOf(cand.provider);
  if (!p?.baseUrl || !p.apiKey) throw new Error(`渠道 ${cand.provider} 缺少地址或密钥`);
  // killTask 可能早于生成器启动：此时 onJoin 还没挂上，必须自己认账退出
  if (joinAc?.killed || options.signal?.aborted) throw new Error('race cancelled');

  const body = {
    model: cand.model,
    messages: toOpenAIMessages(options.messages),
    stream: true,
    stream_options: { include_usage: true },
  };
  const tools = toOpenAITools(options.tools);
  if (tools) body.tools = tools;
  if (options.maxTokens) body.max_tokens = options.maxTokens;
  if (options.temperature !== undefined) body.temperature = options.temperature;

  const ac = new AbortController();
  const onAbort = () => { setTimeout(() => { try { ac.abort(); } catch {} }, 0); };
  options.signal?.addEventListener('abort', onAbort, { once: true });
  const timer = setTimeout(() => { ac.timedOut = true; try { ac.abort(); } catch {} }, FIRST_BYTE_MS);
  // 监听器要活到整个流结束（竞速中止需要掐断流式读取），不能 fetch 完就摘
  try {
  let resp;
  try {
    resp = await fetch(chatUrl(p.baseUrl), {
      method: 'POST',
      headers: { 'content-type': 'application/json', authorization: `Bearer ${p.apiKey}` },
      body: JSON.stringify(body),
      signal: ac.signal,
    });
  } finally {
    clearTimeout(timer);
  }

  if (!resp.ok) {
    let text = '';
    try { text = await resp.text(); } catch { /* ignore */ }
    const err = new Error(text || `HTTP ${resp.status}`);
    err.httpStatus = resp.status;
    err.body = text;
    throw err;
  }

  const ctype = resp.headers.get('content-type') ?? '';
  // 非流式应答（部分渠道忽略 stream 参数）
  if (!ctype.includes('text/event-stream')) {
    const text = await resp.text();
    let json;
    try { json = JSON.parse(text); } catch { throw new Error(text.slice(0, 200) || '上游返回非 JSON'); }
    if (json.error) { const e = new Error(json.error.message ?? 'upstream error'); e.body = text; throw e; }
    const msg = json.choices?.[0]?.message ?? {};
    let idx = 0;
    if (msg.reasoning_content) yield { type: 'reasoning-delta', index: idx++, text: msg.reasoning_content };
    if (msg.content) { yield { type: 'text-delta', index: idx++, text: msg.content }; }
    for (const tc of msg.tool_calls ?? []) {
      yield { type: 'tool-call-delta', index: idx, id: tc.id, name: tc.function?.name, argumentsDelta: tc.function?.arguments ?? '{}' };
      idx += 1;
    }
    yield { type: 'finish', reason: { kind: 'stop' }, usage: readUsage(json.usage) };
    return;
  }

  let reasoningIdx = null;
  let textIdx = null;
  let nextIdx = 0;
  const toolIdxMap = new Map();
  let usage;
  let finishReason = null;
  let sawAny = false;

  if (!resp.body) throw new Error('上游没有返回任何内容');
  for await (const ev of parseSSE(resp.body, ac.signal)) {
    if (ev.done) break;
    if (joinAc?.killed) return;      // 已被判负：停止产出，让上游连接自然收尾
    const d = ev.data;
    const sseErr = sseError(d);
    if (sseErr) {
      const e = new Error(sseErr.message ?? 'upstream stream error');
      e.body = JSON.stringify(sseErr);
      throw e;
    }
    if (d.usage) usage = readUsage(d.usage);
    const choice = d.choices?.[0];
    if (!choice) continue;
    const delta = choice.delta ?? {};

    if (delta.reasoning_content) {
      if (reasoningIdx === null) reasoningIdx = nextIdx++;
      sawAny = true;
      yield { type: 'reasoning-delta', index: reasoningIdx, text: delta.reasoning_content };
    }
    if (typeof delta.content === 'string' && delta.content !== '') {
      if (textIdx === null) textIdx = nextIdx++;
      shared.committed = true;
      sawAny = true;
      yield { type: 'text-delta', index: textIdx, text: delta.content };
    }
    for (const tc of delta.tool_calls ?? []) {
      const local = tc.index ?? 0;
      if (!toolIdxMap.has(local)) toolIdxMap.set(local, nextIdx++);
      shared.committed = true;
      sawAny = true;
      yield {
        type: 'tool-call-delta',
        index: toolIdxMap.get(local),
        id: tc.id ?? '',
        ...(tc.function?.name ? { name: tc.function.name } : {}),
        argumentsDelta: tc.function?.arguments ?? '',
      };
    }
    if (choice.finish_reason) finishReason = choice.finish_reason;
  }

  if (!sawAny) throw new Error('上游没有返回任何内容');
  yield {
    type: 'finish',
    reason: { kind: finishReason === 'length' ? 'max-tokens' : 'stop' },
    ...(usage ? { usage } : {}),
  };
  } finally {
    if (timer) clearTimeout(timer);
    options.signal?.removeEventListener('abort', onAbort);
  }
}

function readUsage(u) {
  if (!u || typeof u !== 'object') return undefined;
  const input = Number(u.prompt_tokens ?? u.input_tokens ?? 0) || 0;
  const output = Number(u.completion_tokens ?? u.output_tokens ?? 0) || 0;
  return { inputTokens: input, outputTokens: output, totalTokens: Number(u.total_tokens ?? input + output) || input + output };
}

/**
 * 按候选池顺序尝试，首个成功产出正文的渠道胜出。
 * 首字前失败 → 摘除该候选并换下一个。
 */
async function* failoverStream(options, exclude = null) {
  const startProvider = options.provider;
  const startModel = options.model;
  // 池渠道的模型清单在发消息这一刻才向引擎要；拿不到就退回当前模型试一次
  if (startProvider && isModelPool(startProvider)) await ensurePoolModels(startProvider);
  // 「渠道已摘除」直切路径：本轮没有新错误，取该渠道被摘除时服务器下发的原始错误。
  // 取 startProvider（被摘掉的原渠道），不是候选渠道，避免串味。
  if (!lastServerError && startProvider) {
    const deadRec = state[startProvider] ?? state[normKey(startProvider, startModel)] ?? state[oldKey(startProvider, startModel)];
    lastServerError = deadRec?.reasonText || '';
    lastErrorKind = deadRec?.cause || deadRec?.kind || '';
  }
  const pool = buildPool(startProvider, startModel, exclude);
  const deadline = Date.now() + TOTAL_BUDGET_MS;
  log(`[start] ${labelOf(startProvider)} / ${startModel} → 候选 ${pool.length} 个：${pool.slice(0, 5).map((c) => c.model).join(',')}${pool.length > 5 ? '…' : ''}`);

  if (pool.length === 0) {
    const msg = isModelPool(startProvider)
      ? `「${labelOf(startProvider)}」里的模型都不可用了，且没有其它可用的渠道池，请到「渠道切换」面板恢复`
      : '没有可用渠道（全部额度耗尽或不可用），请到「渠道切换」面板手动恢复';
    yield { type: 'finish', reason: { kind: 'error', failure: { message: msg, code: 'NO_CHANNEL' } } };
    return;
  }

  // ---- 并发竞速 ----
  // 串行排队是 10 多秒的主因：每个候选 2~3 秒真实往返，纯累加。
  // 现在一次最多并发 RACE_CONCURRENCY 个候选：谁先产出正文谁服务，其余立刻中止；
  // 失败候选的错误详情一落地就记录并摘除，不等整链跑完。
  const RACE_CONCURRENCY = 6;   // 同名层常有 5 个以上候选，4 会排队；代价是一轮多打几个真实请求
  const allTasks = [];
  let raceWon = false;
  let winner = null;
  let lastErr = null;
  let passErr = null;          // 「不值得切换」的错误：全员失败时如实回传
  let tried = 0;
  let raceWake = null;
  let racePending = false;   // 事件标志：唤醒丢失时由下一次循环扫描补处理
  const wakeRace = () => {
    racePending = true;
    const w = raceWake; raceWake = null; if (w) w();
  };
  const waitRace = () => {
    if (racePending || winner) return Promise.resolve();
    return new Promise((res) => { raceWake = res; });
  };
  const waitTask = (st) => {
    if (st.buf.length || st.done) return Promise.resolve();
    return new Promise((res) => { st.wake = res; });
  };
  const killTask = (st, why) => { st.killed = why; st.kill.killed = why; };

  function makeTask(cand) {
    const st = { cand, kill: { killed: '' }, buf: [], wake: null, done: false, err: null, committed: false, killed: '' };
    allTasks.push(st);
    (async () => {
      const shared = { committed: false };
      const pre = [];
      try {
        const gen = providerOf(cand.provider)?.baseUrl
          ? streamChannel(cand, options, shared, st.kill)
          : dispatchChannel(cand, options, st.kill);
        for await (const chunk of gen) {
          if (chunk.type === 'text-delta' || chunk.type === 'tool-call-delta') shared.committed = true;
          if (st.committed) {
            // 消费端可能已被引擎关闭（取消/超时），buf 无上限会一直涨到 OOM
            if (st.buf.length > 20_000) { st.killed = 'buf overflow'; st.kill.killed = 'buf overflow'; throw new Error('race cancelled'); }
            st.buf.push(chunk);
            const w = st.wake; st.wake = null; if (w) w();
            continue;
          }
          if (shared.committed) {
            st.committed = true;
            st.buf.push(...pre.splice(0), chunk);
            wakeRace();
            continue;
          }
          pre.push(chunk);      // 首字前缓存：失败整段丢弃，胜出随正文一起发出
        }
        if (!st.committed) {
          // 流正常结束但没出正文 → 按临时故障处理（同串行版语义）
          const e = new Error('上游没有产出内容');
          e.emptyStream = true;
          throw e;
        }
      } catch (e) {
        st.err = e;
      } finally {
        st.done = true;
        const w = st.wake; st.wake = null; if (w) w();
        wakeRace();
      }
    })().catch((e) => { st.err = e; st.done = true; wakeRace(); });
    return st;
  }

  function handleFailure(st) {
    const cand = st.cand;
    const e = st.err;
    // 胜者已定 / 被竞速中止 / 用户中止后的落败者：不计入、不判死，避免误摘
    if (raceWon || st.killed || options.signal?.aborted) return;
    if (e?.message === 'race cancelled') return;   // 生成器启动前就被 kill
    tried += 1;
    lastErr = e;
    if (e?.emptyStream) {
      const v = { action: 'switch', kind: '额度耗尽', scope: 'channel', policy: 'cooldown', reason: '上游没有产出内容' };
      setLastError(0, '');
      log(`[fail] ${labelOf(cand.provider)} / ${cand.model} 动作=switch 原因=(空流)`);
      const t = deadTarget(cand.provider, cand.model, v);
      markDead(cand.provider, t.model, t.verdict);
      noteGroupFailure(groupOf(cand));
      return;
    }
    const status = e?.httpStatus ?? 0;
    let bodyText = e?.body ?? e?.message ?? '';
    // 裸 abort 抛的是通用 AbortError：超时场景还原成原来的 first-byte 文案，分类语义不变
    if (e?.name === 'AbortError' && !bodyText.includes('first-byte')) bodyText = 'first-byte timeout';
    let v = { ...classify(status, bodyText, labelOf(cand.provider)), status };
    // 池渠道：除了参数错误与余额类，任何失败都换下一个模型（池里模型多，换一个往往就行）
    if (v.action === 'pass' && isModelPool(cand.provider) && !isParamError(status, bodyText) && !isBalanceKind(v.kind)) {
      v = { ...v, action: 'switchTemp', kind: explain(status, bodyText).kind, scope: 'model', policy: 'cooldown' };
    }
    log(`[fail] ${labelOf(cand.provider)} / ${cand.model} 状态=${status || '-'} 动作=${v.action} 原因=${extractErrorInfo(bodyText, 60) || '(空)'}`);
    if (v.action === 'switch' || v.action === 'switchTemp') {
      setLastError(status, bodyText);   // 错误详情一落地就记，面板随时可翻
      const t = deadTarget(cand.provider, cand.model, v);
      // 临时类失败（限流/并发/过载/网络）：60 秒短冷却——串行版是完全不记，
      // 结果同一渠道每条消息重撞；5 分钟又怕网络抖动把全池锁死。60 秒两头都保住。
      const verdict = v.action === 'switchTemp'
        ? { ...t.verdict, policy: 'cooldown', shortCooldown: true }
        : t.verdict;
      markDead(cand.provider, t.model, verdict);
    } else if (!passErr) {
      passErr = { body: bodyText || String(e) };
    }
    // 组屏障：记一次失败。池内全部模型都失败 → 整组挂掉，才轮到下一个池。
    noteGroupFailure(groupOf(cand));
  }

  const tasks = new Set();
  let nextIdx = 0;
  // ---- 组屏障：池内全失败才切下一个池 ----
  // 候选按 group 分组（池渠道：组=池 id；普通渠道：组=normal）。
  // 同一时刻只放行**一个组**的候选：该组候选全部失败后，才把下一组的候选放进来。
  // 这样「池 A 的所有模型都不通过，才切池 B」是硬保证，不会因为并发竞速
  // 让池 A 和池 B 同时被试、导致池 A 没试完就落到池 B。
  // 普通渠道组内部仍是并发竞速（一个组内多渠道同时打，谁先出字谁赢）。
  const groupOf = (c) => c?.group ?? 'normal';
  // 组内候选按 pool 里的原始顺序连续存放，这里记录每个组的候选下标区间
  const groupSpans = [];
  for (let i = 0; i < pool.length; i++) {
    const g = groupOf(pool[i]);
    const last = groupSpans[groupSpans.length - 1];
    if (last && last.g === g) last.end = i + 1;
    else groupSpans.push({ g, start: i, end: i + 1 });
  }
  let curGroup = groupSpans.length ? groupSpans[0].g : 'normal';
  let curGroupEnd = groupSpans.length ? groupSpans[0].end : 0;
  // 当前组已全部失败的组号集合：组内最后一个候选失败时才把整组标记为失败
  const deadGroups = new Set();
  // 每组已失败的候选数：等于该组候选总数 → 整组失败
  const groupFailCount = new Map();
  const groupTotal = new Map();
  for (const s of groupSpans) groupTotal.set(s.g, s.end - s.start);
  /** 记一次组内失败；整组挂了就标记 deadGroups，refill 才会放行下一组 */
  const noteGroupFailure = (g) => {
    if (!g) return;
    const n = (groupFailCount.get(g) ?? 0) + 1;
    groupFailCount.set(g, n);
    if (n >= (groupTotal.get(g) ?? 0)) deadGroups.add(g);
  };
  const groupFailed = (g) => deadGroups.has(g);

  // 槽位永不空着：按 rank 顺序（同名 → 同族 → 其它）填满 RACE_CONCURRENCY 个并发。
  // 同名渠道仍在最前发起（优先），但同名层只有 1 个时不独占槽位——
  // 下层立刻顶上并发，避免等同名慢响应把名额空耗（实测某渠道那轮空等 7.6 秒）。
  //
  // 组屏障：**只约束池渠道**。
  //   池组：同池的模型必须整组全失败，才放行下一个池（用户要的行为）。
  //   普通渠道组：每个渠道自成一组，组内只有 1 个候选，失败即完成，
  //     与原来的并发竞速语义完全一致，不引入串行等待。
  const isPoolGroup = (g) => String(g ?? '').startsWith('pool:');
  const refill = () => {
    while (tasks.size < RACE_CONCURRENCY && nextIdx < pool.length && !options.signal?.aborted) {
      // 池组屏障：当前池组整组失败 → 放行下一个池组
      if (isPoolGroup(curGroup)) {
        if (nextIdx >= curGroupEnd && groupFailed(curGroup)) {
          const nxt = groupSpans.find((s) => s.start >= curGroupEnd && !groupFailed(s.g));
          if (!nxt) break;                 // 没有下一组了，剩下的候选不发放
          curGroup = nxt.g;
          curGroupEnd = nxt.end;
          log(`[group] ${curGroup} 整组失败 → 放行下一组`);
        }
        // 还没轮到当前池组 → 不发放更后面的候选
        if (nextIdx < curGroupEnd) {
          tasks.add(makeTask(pool[nextIdx++]));
          continue;
        }
        break;
      }
      // 普通渠道：照旧并发竞速，直接发放
      tasks.add(makeTask(pool[nextIdx++]));
    }
  };
  if (options.signal && !options.signal.aborted) {
    options.signal.addEventListener('abort', () => { for (const st of allTasks) st.killed = 'aborted'; wakeRace(); }, { once: true });
  }
  refill();

  // 引擎可能提前关闭本生成器（取消消费、上层超时）：finally 里把所有某渠道成任务判负，
  // producer 见到 killed 即停止产出，不留悬挂任务与无界缓冲。
  try {
  while (!winner) {
    if (options.signal?.aborted) {
      for (const st of allTasks) killTask(st, 'aborted');
      yield { type: 'finish', reason: { kind: 'aborted' } };
      return;
    }
    for (const st of [...tasks]) {
      if (st.committed) { winner = st; break; }
      if (st.done) { tasks.delete(st); try { handleFailure(st); } catch (e) { log('[race] 失败处理异常:', e?.message ?? e); } }
    }
    if (winner) break;
    refill();
    if (tasks.size === 0) break;
    if (Date.now() > deadline) {
      lastErr = lastErr ?? new Error('切换预算超时');
      for (const st of tasks) killTask(st, 'race cancelled');
      tasks.clear();
      break;
    }
    if (racePending) { racePending = false; continue; }
    await waitRace();
  }
  } finally {
    if (!winner) for (const st of allTasks) if (!st.done) killTask(st, 'consumer closed');
  }

  if (winner) {
    raceWon = true;
    // 落败的在途请求立刻中止；已失败的照常判死
    for (const st of tasks) if (st !== winner) killTask(st, 'race cancelled');
    for (const st of [...tasks]) {
      if (st !== winner && st.done) { tasks.delete(st); try { handleFailure(st); } catch (e) { log('[race] 失败处理异常:', e?.message ?? e); } }
    }
    reflectSelection(options, winner.cand);
    if (winner.cand.provider !== startProvider || modelKey(winner.cand.model) !== modelKey(startModel)) {
      recordSwitch(startProvider, winner.cand.provider, lastErrorKind || '切换');
    }
    log(`[race] 胜出 ${labelOf(winner.cand.provider)} / ${winner.cand.model}（此前已试掉 ${tried} 个）`);
    while (true) {
      while (winner.buf.length) yield winner.buf.shift();
      if (winner.done) break;
      await waitTask(winner);
    }
    while (winner.buf.length) yield winner.buf.shift();
    if (winner.err) {
      // 胜者吐字后中途失败：无法再切，如实报错（同串行版）
      yield { type: 'finish', reason: { kind: 'error', failure: { message: winner.err?.message ?? String(winner.err), code: 'UPSTREAM_ERROR' } } };
    }
    return;
  }

  // 全员失败：先如实回传「不值得切换」的错误（若有），否则报整链失败
  if (passErr) {
    yield { type: 'finish', reason: { kind: 'error', failure: { message: passErr.body, code: 'UPSTREAM_ERROR' } } };
    return;
  }
  yield {
    type: 'finish',
    reason: {
      kind: 'error',
      failure: {
        message: `候选已并发试完（本轮试了 ${tried} 个）仍全部失败：${lastErr?.message ?? '超时'}。已停止继续切换，请到「渠道切换」面板查看并恢复。`,
        code: 'ALL_CHANNELS_FAILED',
      },
    },
  };
}

// ---------------------------------------------------------------- 每日额度次日探测

let probeTimer = null;
let balanceTimer = null;


async function probeChannel(pid, model) {
  const p = providerOf(pid);
  if (!p?.baseUrl || !p.apiKey) return { ok: false, kind: '缺少地址或密钥' };
  const m = model ?? (p.models?.[0] ?? '');
  if (!m) return { ok: false, kind: '没有可用模型' };
  const ac = new AbortController();
  const t = setTimeout(() => { try { ac.abort(); } catch {} }, 20_000);
  try {
    const resp = await fetch(chatUrl(p.baseUrl), {
      method: 'POST',
      headers: { 'content-type': 'application/json', authorization: `Bearer ${p.apiKey}` },
      body: JSON.stringify({ model: modelNameFor(pid, m), messages: [{ role: 'user', content: 'ping' }], max_tokens: 1 }),
      signal: ac.signal,
    });
    let text = '';
    try { text = await resp.text(); } catch { /* ignore */ }
    const v = classify(resp.status, text, labelOf(pid));
    const good = resp.ok && v.action === 'pass';
    const kind = good ? '' : explain(resp.status, text).kind;
    log(`[probe] ${labelOf(pid)} ${good ? '通过' : `仍不可用（${kind}）`} (HTTP ${resp.status})`);
    return { ok: good, kind, status: resp.status, text };
  } catch (e) {
    log(`[probe] ${labelOf(pid)} 探测失败: ${e?.message ?? e}`);
    return { ok: false, kind: '连接失败' };
  } finally { clearTimeout(t); }
}

/**
 * 内容审核拦截的自检：用中性内容（ping）再打一次。
 * 连 ping 都被拦 → 与用户输入无关，是这条渠道在拒，整条摘除；
 * ping 能过 → 就是刚才那条输入的问题，只摘这次用的模型。
 */
async function selfCheckReviewBlock(pid, model, rawText) {
  const r = await probeChannel(pid, model);
  if (r.ok || !/内容审核拦截|内容审查/.test(r.kind || '')) return;
  const mk = stateKey(pid, model);
  const prev = state[pid] ?? state[mk] ?? {};
  state[pid] = {
    provider: pid, model: null,
    kind: '内容审查', cause: '渠道整体拦截', code: 'content_check',
    until: '', scope: 'channel', policy: 'cooldown',
    reason: prev.reason ?? '', reasonText: prev.reasonText || rawText || r.text || '',
    at: prev.at || Date.now(),
    retryAt: prev.retryAt || Date.now() + MODEL_COOLDOWN_MS,
    probedAt: 0,
  };
  if (model) delete state[mk];
  saveState(); refreshUi();
  log(`[selfcheck] ${labelOf(pid)} 中性内容也被拦 → 判为渠道整体拒绝，整条摘除`);
}

/**
 * 每 10 分钟检查一次：凡是到了重试时间的摘除记录都探测一遍，通过就回池。
 * 不区分"签到类/充值类"——每日额度到 0 点、积分类过几个小时补上，探测一次就知道，
 * 比写死"哪些站点次日恢复"可靠。
 */
async function tickAutoProbe() {
  const now = Date.now();
  const due = Object.entries(state).filter(([, v]) => v.retryAt && now >= v.retryAt && !v.probing);
  if (due.length === 0) return;
  for (const [key, v] of due) {
    if (v.probing) continue;
    // 账号渠道余额类摘除：内置渠道没有 baseUrl 探不了，改查余额接口，有钱才回池
    if (v.provider === ACCOUNT_PID && isBalanceKind(v.kind)) {
      const amount = await accountBalance();
      if (amount !== null && amount > 0) {
        delete state[key];
        saveState(); refreshUi();
        log(`[probe] ${labelOf(v.provider)} 余额已恢复（${amount.toFixed(2)}）→ 重新入池`);
      } else {
        v.probedAt = now;
        v.retryAt = now + BALANCE_RECHECK_MS;
        saveState();
      }
      continue;
    }
    v.probing = 1;
    const { ok: good } = await probeChannel(v.provider, v.model);
    delete v.probing;
    if (good) {
      delete state[key];
      saveState();
      refreshUi();
      log(`[probe] ${labelOf(v.provider)} 已恢复，重新入池`);
    } else {
      v.probedAt = now;
      // 每日额度：下个 0 点为主，但白天也每 30 分钟复查一次（签到后能尽快回池）；
      // 其余类型：6 小时后再探
      v.retryAt = v.policy === 'daily'
        ? Math.min(nextMidnight(now), now + DAILY_RETRY_MS)
        : now + AUTO_PROBE_MS;
      saveState();
    }
  }
}

// ---------------------------------------------------------------- 余额巡检（DeepSeek Account）

/** 归一化账号余额：充值 + 赠送合计（与「账号」页两栏同源）。读不到返回 null，绝不拿 null 当 0 摘渠道 */
function normalizeAccountBalance(value) {
  if (!value || value.status !== 'ready' || !Array.isArray(value.value)) return null;
  const wallets = value.value
    .map((w) => ({ currency: w?.currency, amount: Number(w?.balance) }))
    .filter((w) => Number.isFinite(w.amount));
  if (!wallets.length) return null;
  const chosen = wallets.find((w) => w.currency === 'CNY') ?? wallets[0];
  const gift = (Array.isArray(value.bonusWallets) ? value.bonusWallets : [])
    .filter((w) => w?.currency === chosen.currency)
    .reduce((sum, w) => sum + (Number(w?.balance) || 0), 0);
  return { amount: chosen.amount + gift, currency: chosen.currency };
}

let balanceCache = { at: 0, amount: null, currency: 'CNY' };
let balanceInflight = null;

/** 带缓存读余额；接口失败/未登录返回 null（不据此摘除） */
function accountBalance() {
  const acc = accountService();
  if (!acc || typeof acc.getBalance !== 'function') return Promise.resolve(null);
  if (Date.now() - balanceCache.at < BALANCE_TTL_MS) return Promise.resolve(balanceCache.amount);
  if (balanceInflight) return balanceInflight;
  const client = { version: '0.2.1', locale: 'zh-CN', timezoneOffsetSeconds: -new Date().getTimezoneOffset() * 60 };
  balanceInflight = Promise.resolve(acc.getBalance(client))
    .then((v) => {
      const picked = normalizeAccountBalance(v);
      balanceCache.at = Date.now();
      if (picked) { balanceCache.amount = picked.amount; balanceCache.currency = picked.currency; refreshUi(); }
      return picked ? picked.amount : null;
    })
    .catch(() => { balanceCache.at = Date.now(); return null; })
    .finally(() => { balanceInflight = null; });
  return balanceInflight;
}

const balanceDead = () => isBalanceKind(state[ACCOUNT_PID]?.kind);

/**
 * 余额 ≤ 0 → 整条渠道摘除（账号级，池渠道也不豁免）；
 * 充值后 > 0 → 自动回池。只动「余额耗尽」记录，不碰密钥失效等人工恢复项。
 */
async function tickBalance() {
  if (!PROVIDERS[ACCOUNT_PID]) return;
  const amount = await accountBalance();
  if (amount === null) return;
  if (amount <= 0) {
    if (!balanceDead()) {
      const sym = balanceCache.currency === 'USD' ? '$' : '¥';
      markDead(ACCOUNT_PID, null, {
        kind: '余额耗尽', scope: 'channel', policy: 'cooldown',
        reason: `账号余额 ${sym}0.00（充值+赠送），自动摘除`,
        reasonText: `账户余额为 0（充值+赠送合计 ${sym}${amount.toFixed(2)}）`,
      });
      log(`[balance] DeepSeek Account 余额 ${sym}${amount.toFixed(2)} → 整条渠道摘除`);
    }
  } else if (balanceDead()) {
    delete state[ACCOUNT_PID];
    saveState(); refreshUi();
    log(`[balance] DeepSeek Account 余额已恢复（${balanceCache.currency} ${amount.toFixed(2)}）→ 重新入池`);
  }
}

// ---------------------------------------------------------------- 插件入口

export const name = 'local-channel-failover';

export function apply(ctx) {
  LOGGER = (...a) => { try { ctx.logger.info?.(...a); } catch {} };
  PLUGIN_CTX = ctx;
  // sessions 可能在插件之后才就绪：inject 兜住迟到的服务，别只认 apply 那一刻
  try { ctx.inject(['sessions'], () => { log('[init] 会话服务已就绪（可回写选中项）'); }); } catch {}
  // 引擎就绪后只刷新渠道清单与名字；池渠道的模型清单等真的发消息时再要
  try { ctx.inject(['llm'], () => { syncProviders(true); }); } catch {}
  // 选择弹窗隐藏已摘除渠道：覆写 sessionController.modelCatalog 实例方法，
  // 只过滤 remote 返回给「选择模型弹窗」的渠道目录，设置 › 模型页读 configEditor 不受影响。
  // 恢复/摘除都会触发 llm/adapters-updated → 弹窗 catalog 自动重取，无需手动刷新。
  try {
    ctx.inject(['sessionController'], (sc) => {
      const scv = sc?.sessionController ?? sc ?? null;
      if (!scv || typeof scv.modelCatalog !== 'function') return;
      const orig = scv.modelCatalog;
      if (orig.__failoverFiltered) return;
      const wrapper = async function (...args) {
        const out = await Reflect.apply(orig, this, args);
        try {
        if (!out || !Array.isArray(out.groups)) return out;
        // 整渠道摘除 → 整个 group 滤掉；只摘了模型 → 保留渠道，滤掉摘除的模型
        out.groups = out.groups.filter((g) => {
          if (!g || !g.id) return true;
          if (isDead(g.id, null)) return false
          const alive = (g.models ?? []).filter((m) => !isDead(g.id, m?.id));
          if (alive.length === g.models.length) return true;
          g.models = alive;
          return alive.length > 0;
        });
        return out;
        } catch (e) {
          // 过滤本身出错绝不能影响选模：原样交回，只记日志
          log('[catalog] 摘除过滤异常（已退回原始目录）:', e?.message ?? e);
          return out;
        }
      };
      wrapper.__failoverFiltered = true;
      scv.modelCatalog = wrapper;
      log('[init] 已挂载 modelCatalog 过滤：选择弹窗隐藏已摘除渠道');
    });
  } catch (e) { log('[init] modelCatalog 过滤挂载失败:', e?.message ?? e); }
  const poolIds = Object.keys(PROVIDERS).filter((id) => isModelPool(id));
  log(`[init] 载入 ${Object.keys(PROVIDERS).length} 个渠道（配置 + 引擎），链 ${chainCfg().length} 项，会话服务 ${sessionsService() ? '已就绪' : '暂未就绪'}`);
  log(`[log] 日志目录 ${LOG_DIR}，按天一个文件，保留 ${LOG_KEEP_DAYS} 天`);
  log(`[init] 判定为渠道池 ${poolIds.length} 个：${poolIds.map((id) => `${id}(${labelOf(id)})`).join('、') || '无'}`);
  const gData = readGroups();
  log(`[init] 模型分组 ${Object.keys(gData?.auto ?? {}).length} 组（人工覆盖 ${Object.keys(gData?.user ?? {}).length} 组）`);

  /**
   * 引擎渠道/模型热更新（用户改了渠道配置、增删渠道、恢复摘除）→ 立即重读渠道清单并刷新面板。
   * 没有这条，PROVIDERS 只靠 llm/stream 拦截时惰性刷新，改配置要重启引擎才看到新渠道。
   */
  try {
    // 引擎启动时会为每个模型列表逐个广播，实测一轮几十次。原来每收到一次就
    // 强制重解析配置 + 写分组文件 + 写日志，启动被白白拖慢一两秒。
    // 这里合并成一次：300ms 内的连续广播只处理最后一拍。
    let adaptersTimer = null
    const handleAdaptersUpdated = () => {
      adaptersTimer = null
      try {
        // 不再传 force：引擎渠道名字每次都会重读（engineNames），
        // 而配置文件靠 mtime 判断，没改动就不必再解一遍 YAML。
        syncProviders();
        writeGroups();
        refreshUi();
        log(`[update] 引擎渠道已更新，重读 ${Object.keys(PROVIDERS).length} 个渠道`);
      } catch (e) { log('[update] adapters-updated 处理失败:', e?.message ?? e); }
    }
    ctx.on('llm/adapters-updated', () => {
      if (adaptersTimer) return
      adaptersTimer = setTimeout(handleAdaptersUpdated, 300)
      if (adaptersTimer.unref) adaptersTimer.unref()
    })
    ctx.effect(() => async () => { if (adaptersTimer) { clearTimeout(adaptersTimer); adaptersTimer = null; } }, 'chan-failover: stop adapters debounce');
    log('[init] 已监听 llm/adapters-updated：渠道配置改动热生效（300ms 合并窗口）');
  } catch (e) { log('[init] adapters-updated 监听挂载失败:', e?.message ?? e); }

  /**
   * 拦截模型请求：原渠道可用就放行；已摘除或首字前失败就换渠道。
   * 这是"一次请求内连续切换直到成功"的关键。
   */
  ctx.on('llm/stream', (options, next) => {
    try {
      syncProviders();
      // 每次请求开始清空上一次的原因，避免连续切换时长条显示过期原因
      // （上一轮的失败原因串到这一轮的切换上）
      setLastError(0, '');
      const pid = options?.provider;
      if (!pid || !providerOf(pid)) return next(); // 不是本插件纳管的渠道，完全不干预

      // 账号渠道发消息前先看余额（5 分钟缓存）：为 0 不等撞 402，直接走摘除直切
      if (pid === ACCOUNT_PID && !isDead(pid, options.model)) {
        accountBalance().then((a) => {
          if (a !== null && a <= 0) tickBalance().catch(() => {});
        }).catch(() => {});
      }

      // 池渠道不指定推理档位：里面的模型能力五花八门，指定档位会被引擎本地校验
      // 直接挡回去（"当前模型不支持此推理档位"），请求根本发不出去，也就无从切换。
      if (isModelPool(pid) && options?.reasoningEffort !== undefined) {
        const { reasoningEffort: _drop, ...rest } = options;
        options = rest;
        log(`[options] 池渠道不指定推理档位（原档位 ${_drop}）`);
      }

      if (!isDead(pid, options.model)) {
        // 原渠道看着还行 → 交给引擎原来的实现；若它首字前失败，下面包装里接管
        const base = next();
        return wrapStream(base, options);
      }
      // 用户手动换了模型（与上次写回值、起点都不同）→ 更新本轮起点
      {
        const sid0 = options?.sessionId ? String(options.sessionId) : '';
        const rec0 = sid0 ? poolOrigin.get(sid0) : null;
        if (rec0?.written && options?.model
          && modelKey(options.model) !== modelKey(rec0.written)
          && modelKey(options.model) !== modelKey(rec0.origin ?? '')) {
          rec0.origin = options.model;
          rec0.written = null;
          log(`[origin] 用户手动换模型 → ${options.model}`);
        }
      }
      // 已摘除 → 直接由插件接管，换可用渠道
      return failoverStream(withOrigin(options));
    } catch (e) {
      log('[llm/stream] 拦截异常（回退原生）:', e?.message ?? e);
      return next();
    }
  });

  /** 包装原生流：首字前失败就记录摘除并改用插件自己的切换流 */
  async function* wrapStream(base, options) {
    const shared = { committed: false };
    let started = false;
    let servedOnce = false;
    try {
      for await (const chunk of base) {
        if (chunk.type === 'text-delta' || chunk.type === 'tool-call-delta') { shared.committed = true; started = true; }
        // 原生渠道真的出字了：记下本会话实际服务渠道（没切换时状态条也显示真值）
        if (!servedOnce && options?.sessionId
          && (chunk.type === 'text-delta' || chunk.type === 'reasoning-delta' || chunk.type === 'tool-call-delta')) {
          servedOnce = true;
          served.set(String(options.sessionId), { provider: options.provider, model: options.model, label: labelOf(options.provider), at: Date.now() });
        }
        if (chunk.type === 'finish' && chunk.reason?.kind === 'error' && !shared.committed) {
          const failure = chunk.reason.failure ?? {};
          const rawFail = `${failure.message ?? ''} ${safeJson(failure.detail)}`.trim();
          let v = classify(0, rawFail, labelOf(options.provider));
          if (v.action === 'pass' && isModelPool(options.provider) && !isParamError(0, rawFail) && !isBalanceKind(v.kind)) {
            v = { ...v, action: 'switchTemp', kind: explain(0, rawFail).kind, scope: 'model', policy: 'cooldown' };
          }
          log(`[fail] ${labelOf(options.provider)} / ${options.model} 动作=${v.action} 原因=${extractErrorInfo(rawFail, 60) || '(空)'}`);
          if (v.action === 'switch' || v.action === 'switchTemp') {
            setLastError(0, `${failure.message ?? ''} ${safeJson(failure.detail)}`.trim());
            const poolNow = isModelPool(options.provider);
            if (v.action === 'switch' || (poolNow && v.action === 'switchTemp')) {
              const t = deadTarget(options.provider, options.model, v);
              const verdict = (poolNow && v.action === 'switchTemp')
                ? { ...t.verdict, policy: 'cooldown', shortCooldown: true }
                : t.verdict;
              markDead(options.provider, t.model, verdict);
            }
            log(`[wrap] 原生渠道 ${labelOf(options.provider)} 失败(${v.kind}) → 改用切换流`);
            yield* failoverStream(withOrigin(options), options.provider); // 本次跳过刚失败的渠道
            return;
          }
        }
        yield chunk;
      }
    } catch (e) {
      if (!shared.committed) {
        const rawFail = e?.message ?? '';
        let v = classify(0, rawFail, labelOf(options.provider));
        if (v.action === 'pass' && isModelPool(options.provider) && !isParamError(0, rawFail) && !isBalanceKind(v.kind)) {
          v = { ...v, action: 'switchTemp', kind: explain(0, rawFail).kind, scope: 'model', policy: 'cooldown' };
        }
        log(`[fail] ${labelOf(options.provider)} / ${options.model} 动作=${v.action} 原因=${extractErrorInfo(rawFail, 60) || '(空)'}`);
        if (v.action === 'switch' || v.action === 'switchTemp') {
          setLastError(0, e?.message ?? '');
          const poolNow = isModelPool(options.provider);
          if (v.action === 'switch' || (poolNow && v.action === 'switchTemp')) {
            const t = deadTarget(options.provider, options.model, v);
            const verdict = (poolNow && v.action === 'switchTemp')
              ? { ...t.verdict, policy: 'cooldown', shortCooldown: true }
              : t.verdict;
            markDead(options.provider, t.model, verdict);
          }
          yield* failoverStream(withOrigin(options), options.provider);
          return;
        }
      }
      throw e;
    }
  }

  // 每日额度类：每天 0 点后探测一次
  tickAutoProbe().catch(() => {});
  probeTimer = setInterval(() => { tickAutoProbe().catch(() => {}); }, 10 * 60_000);
  if (probeTimer.unref) probeTimer.unref();

  // 弹窗可见性对账：冷却到期回池不写盘，靠这条低频广播让弹窗重取 catalog（最迟 30 秒）
  const viewTimer = setInterval(() => { try { checkDeadView(); } catch {} }, 30_000);
  if (viewTimer.unref) viewTimer.unref();
  ctx.effect(() => async () => { clearInterval(viewTimer); }, 'chan-failover: stop view timer');

  ctx.effect(() => async () => { if (probeTimer) clearInterval(probeTimer); }, 'chan-failover: stop probe');

  // 余额巡检：服务就绪后查一次；余额≤0 摘除后每 10 分钟复查（充值即回池）
  try {
    ctx.inject(['deepseekAccount'], () => {
      tickBalance().catch(() => {});
      if (!balanceTimer) {
        balanceTimer = setInterval(() => { tickBalance().catch(() => {}); }, BALANCE_RECHECK_MS);
        if (balanceTimer.unref) balanceTimer.unref();
      }
    });
  } catch (e) { log('[balance] deepseekAccount 监听挂载失败:', e?.message ?? e); }
  ctx.effect(() => async () => { if (balanceTimer) { clearInterval(balanceTimer); balanceTimer = null; } }, 'chan-failover: stop balance');

  ctx.inject(['dshGo'], (ctx) => {
    ctx.dshGo.panel('failover', {
      view: (scope, caps) => {
        const zh = !String(caps.locale ?? '').startsWith('en');
        return {
          v: 2, type: 'stack',
          title: zh ? '渠道切换' : 'Failover',
          accent: 'teal',
          children: [
            { type: 'callout', tone: 'info', text: zh
              ? '额度耗尽时在当前这条消息里直接换渠道，你不用重发。每日额度类会在次日 0 点后自动探测回池；余额/key 类需手动恢复。'
              : 'Fails over inside the same message. Daily-quota channels re-probe after midnight; balance/key failures need a manual restore.' },
            { type: 'actions', items: [
              { label: zh ? '刷新' : 'Refresh', action: 'refresh' },
              { label: zh ? '全部恢复' : 'Restore all', action: 'restoreAll' },
            ] },
            ...(() => {
              const ui = readPanelUi();
              const sec = (key, title, body) => ({
                type: 'stack',
                children: [
                  { type: 'actions', items: [{
                    label: `${ui[key] ? '▼' : '▶'} ${title}`,
                    action: { id: 'toggle', args: { key } },
                  }] },
                  ...(ui[key] ? body : []),
                ],
              });
              return [
                sec('current', zh ? '本会话实际通道' : 'Served by', [
                  { type: 'keyValue', items: { $: 'data.current' } },
                ]),
                sec('channels', zh ? '渠道状态' : 'Channels', [
                  { type: 'table', columns: zh ? ['渠道', '说明', '状态'] : ['Channel', 'Note', 'State'], rows: { $: 'data.channelRows' } },
                ]),
                sec('failures', zh ? '失败详情（点一行可恢复）' : 'Failures', [
                  { type: 'list', items: { $: 'data.failures' } },
                ]),
                sec('history', zh ? '切换历史' : 'Recent', [
                  { type: 'list', items: { $: 'data.history' } },
                ]),
              ];
            })(),
          ],
        };
      },
      data: (scope, emit, caps) => {
        let stopped = false;
        const push = () => {
          if (stopped) return;
          // 定时器直接调本函数：任何抛错都是 uncaughtException（进程崩），整体兜住
          try { pushInner(); } catch (e) { log('[panel] 渠道状态刷新异常:', e?.message ?? e); }
        };
        const pushInner = () => {
          const zh = !String(caps.locale ?? '').startsWith('en');
          syncProviders();
          const rows = Object.values(PROVIDERS).map((p) => {
            const st = state[p.provider] ?? Object.entries(state).find(([k]) => k.startsWith(p.provider + '::'))?.[1];
            const dead = !!st;
            const when = st?.retryAt ? new Date(st.retryAt).toLocaleString() : '';
            const recover = st?.policy === 'daily' ? (when ? `次日 ${new Date(st.retryAt).toLocaleTimeString()} 探测` : '次日探测')
              : st?.policy === 'sticky' ? (zh ? '需手动恢复' : 'manual')
                : when ? `${when} 重试` : '';
            const deadModels = Object.values(state).filter((v) => v.provider === p.provider && v.model && v.scope === 'model');
            const total = p.models.includes('*') ? null : p.models.length;
            const pool = isModelPool(p.provider);
            const poolInfo = pool && total
              ? `${total - deadModels.length}/${total} 个模型可用 · 池内换模型，全挂才切下一个池`
              : `${total ?? '任意'} 个模型 · 可跨渠道切换`;
            return {
              title: (dead ? '✗ ' : '✓ ') + p.label,
              // 结论 + 错误码 + 恢复方式，一行就能判断为什么用不了
              subtitle: dead
                ? [st.cause || st.kind || '已摘除', st.code ? `错误码 ${st.code}` : '', recover].filter(Boolean).join(' · ')
                : `${poolInfo}${deadModels.length ? `（已摘 ${deadModels.length} 个模型）` : ''}`,
              trailing: dead ? (zh ? '已摘除' : 'off') : '',
              tone: dead ? 'warn' : 'good',
              action: dead ? { id: 'restore', args: { provider: p.provider } } : undefined,
            };
          });
          // 状态列只放圆点：绿点可用、红点不可用，文字太长会被表格列宽截掉
          // 配置里的自定义渠道 + DeepSeek Account 进这张表；其它渠道池（配置外注入的）不显示
          const channelRows = Object.values(PROVIDERS)
            .filter((p) => !isModelPool(p.provider) || p.provider === ACCOUNT_PID)
            .map((p) => {
            const st = state[p.provider] ?? Object.entries(state).find(([k]) => k.startsWith(p.provider + '::'))?.[1];
            // DeepSeek Account：说明列直接显示真实余额（可能为负），不拼恢复时间
            if (p.provider === ACCOUNT_PID) {
              const amount = balanceCache.amount;
              if (amount === null) return [p.label, st ? (st.cause || st.kind || '') : '', st ? '🔴' : '🟢'];
              const sym = balanceCache.currency === 'USD' ? '$' : '¥';
              const text = (Number(amount) < 0 ? '-' : '') + sym + Math.abs(amount).toFixed(2);
              return [p.label, text, amount <= 0 ? '🔴' : '🟢'];
            }
            if (!st) return [p.label, '', '🟢'];
            // 每日额度统一写「次日 0 点」，不显示 00:00:05 这种秒数
            const hhmm = formatTime(st.retryAt);
            const recover = st.policy === 'daily' ? hhmm
              : hhmm ? `${hhmm} 重试`
                : (zh ? '手动' : 'manual');
            return [p.label, recover, '🔴'];
          });

          const failures = Object.entries(state).slice(0, 12).map(([k, v]) => {
            const q = String(v.reasonText || v.reason || '').replace(/\s+/g, ' ').trim();
            return {
              title: `${labelOf(v.provider) || v.provider}${v.model ? ' × ' + v.model : ''}：${v.cause || v.kind || '已摘除'}`,
              subtitle: [v.code ? `错误码 ${v.code}` : '', q.length > 90 ? `${q.slice(0, 90)}…` : q].filter(Boolean).join(' · '),
              trailing: v.until || formatTime(v.retryAt) || (v.policy === 'sticky' ? '需手动' : ''),
              tone: 'warn',
              action: { id: 'restore', args: { provider: v.provider } },
            };
          });
          const hist = history.slice(0, 10).map((h) => ({
            title: `${h.fromId ? labelOf(h.fromId) : (h.from || '—')} → ${h.toId ? labelOf(h.toId) : (h.to || '—')}`,
            subtitle: h.reason ?? '', trailing: new Date(h.at).toLocaleTimeString(), tone: 'info',
          }));
          const here = scope?.sessionId ? served.get(String(scope.sessionId)) : undefined;
          // 本会话实际通道：渠道名 + 模型 + 切换时间 + 该渠道实时状态详情
          const curProvider = here?.provider;
          const curSt = curProvider ? (state[curProvider] ?? Object.entries(state).find(([k]) => k.startsWith(curProvider + '::'))?.[1]) : undefined;
          const current = here
            ? [
              [zh ? '本会话实际渠道' : 'Served by', labelOf(here.provider) || here.provider],
              [zh ? '模型' : 'Model', here.model],
              [zh ? '切换时间' : 'Switched', new Date(here.at).toLocaleTimeString()],
              ...(curSt
                ? [
                  [zh ? '状态' : 'State', curSt.cause || curSt.kind || '已摘除'],
                  ...(curSt.code ? [[zh ? '错误码' : 'Code', curSt.code]] : []),
                  ...(curSt.retryAt ? [[zh ? '恢复' : 'Recover', new Date(curSt.retryAt).toLocaleString()]] : []),
                ]
                : [[zh ? '状态' : 'State', zh ? '正常可用' : 'ok']]),
            ]
            : [[zh ? '本会话实际渠道' : 'Served by', zh ? '沿用你选的渠道（本次未发生切换）' : 'your choice (no switch yet)']];
          emit({ channelRows, failures, history: hist, current });
        };
        uiRefreshers.add(push);
        push();
        const timer = setInterval(push, 15_000); // 兜底轮询；切换/恢复由 refreshUi 即时触发
        return () => { stopped = true; clearInterval(timer); uiRefreshers.delete(push); };
      },
      actions: {
        refresh: () => ({ refresh: true, toast: '已刷新' }),
        toggle: (scope, event) => {
          const key = event?.args?.key ?? event?.value?.key;
          if (!key) return { toast: '未指定分区' };
          const ui = readPanelUi();
          ui[key] = !ui[key];
          writePanelUi(ui);
          return { refresh: true };
        },
        restoreAll: () => {
          state = {}; saveState(); refreshUi();
          log('[panel] 已恢复全部渠道');
          return { refresh: true, toast: '已恢复全部渠道' };
        },
        restore: (scope, event) => {
          const pid = event?.args?.provider ?? event?.value?.provider;
          if (!pid) return { toast: '未指定渠道' };
          delete state[pid];
          for (const k of Object.keys(state)) if (k.startsWith(pid + '::')) delete state[k];
          saveState();
          refreshUi();
          log(`[panel] 已恢复 ${labelOf(pid)}`);
          return { refresh: true, toast: '已恢复该渠道' };
        },
      },
    });

    // 输入框上方的临时 toast 条：切换瞬间显示 ⚠ 已切换 → XX，5 秒后自动隐藏。
    ctx.dshGo.strip('served', (scope, emit) => {
      const push = () => { try { pushInner(); } catch (e) { log('[strip] 状态条刷新异常:', e?.message ?? e); } };
      const pushInner = () => {
        const sid = scope?.sessionId ? String(scope.sessionId) : '';
        const rec = sid ? toasts.get(sid) : null;
        if (!rec || Date.now() - rec.at > TOAST_MS) { emit(null); return; }
        syncProviders(); // 名字实时：渠道改了名，长条下一拍就跟着变
        const full = fullToast(rec);
        const tick = Math.floor((Date.now() - rec.at) / SCROLL_MS);
        emit({ text: scrollWindow(full, tick), icon: 'warning', tone: 'bad' });
      };
      uiRefreshers.add(push);
      push();
      const t = setInterval(push, 1_000);
      return () => { clearInterval(t); uiRefreshers.delete(push); };
    });
  });
}

// 测试用导出（不影响插件加载，cordis 只取 name 与 apply）
export { streamChannel, failoverStream, buildPool, classify, explain, isDead, extractErrorInfo, errorTag, markDead, syncProviders, labelOf, toastText, fullToast, scrollWindow, isModelPool, ensurePoolModels, chineseKey, readGroups, writeGroups, rankedChain, PROVIDERS as _providers };

/**
 * 合并进模型管理后供同包面板直接读取的摘除信息。
 * 同进程同模块，不必再跨目录读 state.json（合并前靠文件 mtime 缓存，慢且易失同步）。
 * @returns 命中则返回记录（含 kind/cause/code/retryAt/policy/scope/model），未摘除返回 null
 */
export function deadInfo(providerId, modelId) {
  if (!providerId) return null;
  const ch = state[providerId];
  if (ch) {
    // 渠道级记录：粘性恒算摘除，冷却看到点为止
    if (ch.policy === 'sticky') return ch;
    if (ch.retryAt && Date.now() < ch.retryAt) return ch;
    // 到期未探明前仍按"可用"处理，与 isDead 保持一致
  }
  if (modelId) {
    const mk = state[stateKey(providerId, modelId)];
    if (mk) {
      if (mk.policy === 'sticky') return mk;
      if (mk.retryAt && Date.now() < mk.retryAt) return mk;
    }
    for (const v of Object.values(state)) {
      if (v.provider !== providerId || !v.model) continue;
      if (!sameModel(v.model, modelId)) continue;
      if (v.policy === 'sticky' || (v.retryAt && Date.now() < v.retryAt)) return v;
    }
  }
  return null;
}

/** 面板用：全部摘除记录的快照（键为 provider 或 provider::model） */
export function deadState() { return { ...state }; }

/** 面板用：恢复单渠道 / 全部，语义与切换面板一致 */
export function restoreChannel(pid) {
  if (!pid) return 0;
  let n = 0;
  if (state[pid]) { delete state[pid]; n++; }
  for (const k of Object.keys(state)) if (k.startsWith(pid + '::')) { delete state[k]; n++; }
  if (n) { saveState(); refreshUi(); }
  return n;
}

export function restoreAllChannels() {
  const n = Object.keys(state).length;
  state = {};
  saveState(); refreshUi();
  return n;
}

/** 面板用：渠道清单与实时状态（渠道切换二级界面直接渲染这份数据） */
export function channelStatus() {
  syncProviders();
  return Object.values(PROVIDERS).map((p) => {
    const st = state[p.provider] ?? Object.entries(state).find(([k]) => k.startsWith(p.provider + '::'))?.[1];
    const deadModels = Object.values(state).filter((v) => v.provider === p.provider && v.model && v.scope === 'model');
    const total = p.models.includes('*') ? null : p.models.length;
    return {
      provider: p.provider,
      label: p.label,
      dead: !!st,
      st: st ?? null,
      pool: isModelPool(p.provider),
      total,
      deadModels: deadModels.length,
    };
  });
}

/** 面板用：切换历史（最近 N 条） */
export function switchHistory(limit = 10) { return history.slice(0, limit); }
