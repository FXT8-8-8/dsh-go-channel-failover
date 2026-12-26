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
import net from 'node:net';
import path from 'node:path';
import { execFileSync, spawn } from 'node:child_process';
import { createRequire } from 'node:module';
import { randomUUID } from 'node:crypto';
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
/**
 * 工具调用编号兜底（防止 format v4 tool/result at seq N requires toolCallId matching its tool source）。
 * 上游偶发 tool_call 缺 id 或先空后补 id：引擎 toolcall_start / toolcall_end 各自补的随机 id
 * 会与会话里 tool/result 的 callId 对不上，整条会话从此打不开。
 * 插件作为渠道层统一锁死「同一轮、同一个工具调用」的 id，并把空 id 补成 call_<uuid>。
 * 映射只在本次请求内有效，不跨会话落盘。
 */
const TOOL_ID_LOCK = new Map();   // `${sessionId}::${localIndex}` -> { stable, upstream }

function toolIdKey(sessionId, localIndex) {
  return `${String(sessionId ?? '')}::${localIndex}`;
}

function stableToolCallId(rawId, key) {
  const raw = typeof rawId === 'string' ? rawId.trim() : '';
  const prev = TOOL_ID_LOCK.get(key);
  if (prev) {
    if (raw && !prev.upstream) prev.upstream = raw;
    return prev.stable;
  }
  const stable = raw || `call_${randomUUID()}`;
  TOOL_ID_LOCK.set(key, { stable, upstream: raw || stable });
  return stable;
}

function normalizeToolCallChunk(chunk, options) {
  if (chunk?.type !== 'tool-call-delta') return chunk;
  const local = chunk.toolIndex ?? chunk.index;
  const key = toolIdKey(options?.sessionId, local);
  const stable = stableToolCallId(chunk.id, key);
  const { toolIndex: _drop, ...rest } = chunk;
  if (stable === chunk.id && _drop === undefined) return chunk;
  return { ...rest, id: stable };
}

/** 统一包一层：所有出口（原生流 / 引擎派发 / 插件切换流）都锁死工具调用 id */
function withToolIdGuard(stream, options) {
  return (async function* () {
    for await (const chunk of stream) yield normalizeToolCallChunk(chunk, options);
  })();
}

/**
 * 渠道聚合（local-credit-expiry）落盘的余额快照。
 *
 * 【为什么读它 —— 两个插件的解耦点】
 *
 * 渠道聚合负责**账号层**：每个渠道下面有哪几个号、每个号还剩多少分、
 * 哪个号该先用。它把这些写进 `~/.dsh/channel-hub/credit-snapshot.json`
 * （每条 grant 带 source=渠道、accountId=账号、amount=余额、expiresAt=到期）。
 *
 * 本插件负责**请求层**：这次请求这个渠道/模型还能不能发、发不了换谁。
 *
 * 两边原本会打架的地方：额度类失败（余额不足 / 积分不足 / 402）——
 * 本插件原先一律**整条渠道摘除**（sticky，6 小时后才探活），
 * 可渠道聚合那边明明还能换个有分的号继续用。整条摘掉 ⇒ 换号权被作废，
 * 渠道白白消失 6 小时。
 *
 * 现在：**只读**这份快照判断「这个渠道还有没有别的号有分」。
 *   · 还有别的号有分 ⇒ 不整条摘，降级成「渠道×模型」级（只摘这一个组合），
 *     换号交给渠道聚合去排；本插件继续尝试池里的下一个模型/渠道。
 *   · 一个号都没有 ⇒ 整条摘除（这才是真的没钱了）。
 *
 * ⚠️ **单向解耦**：本插件只读这个文件，从不写。
 * 渠道聚合没装 / 文件不存在 / 读不出来 ⇒ 一律按「查不到」处理，
 * 保持改动前的行为（整条摘除），不依赖渠道聚合也能独立工作。
 */
const CREDIT_SNAPSHOT_PATH = path.join(DSH_HOME, 'channel-hub', 'credit-snapshot.json');


let LOGGER = (...a) => console.log(new Date().toISOString(), ...a);

// ---------------------------------------------------------------- 面板折叠状态
const SECTION_DEFAULT = { current: true, chain: true, channels: true, pools: true, failures: true, history: true, groups: true };
function readPanelUi() {
  try { return { ...SECTION_DEFAULT, ...(readJsonWithRecovery(PANEL_UI_PATH, {}) || {}) }; }
  catch { return { ...SECTION_DEFAULT }; }
}
function writePanelUi(ui) {
  writeJsonAtomic(PANEL_UI_PATH, ui);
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


/** 已写字节数在内存里累计：原来每写一行就 statSync 一次，切换密集时是纯浪费的系统调用 */
let logBytes = 0;
let logBytesDay = '';

function fileLog(line) {
  try {
    pruneLogs();
    const p = logFilePath();   // 内部会更新 logDay
    if (logBytesDay !== logDay) {
      try { logBytes = fs.statSync(p).size; } catch { logBytes = 0; }
      logBytesDay = logDay;
    }
    fs.appendFileSync(p, line + '\n');
    logBytes += Buffer.byteLength(line) + 1;
    if (logBytes > LOG_MAX_BYTES) {
      try { fs.renameSync(p, p.replace(/\.log$/, `.${Date.now()}.log`)); } catch { /* ignore */ }
      logBytes = 0;
    }
  } catch { /* 日志失败不影响主流程 */ }
}

/**
 * 敏感信息脱敏：日志与 state 里会存服务器原始错误，个别上游会把 key 回显进报错。
 * 只处理已知几种形态，不碰正常中文与普通文本。
 */
function redactSecrets(text) {
  return String(text ?? '')
    .replace(/\bsk-[A-Za-z0-9_-]{6,}/g, 'sk-***')
    .replace(/\b(hf|ghp|gho|glpat)-[A-Za-z0-9_-]{8,}/g, '$1-***')
    .replace(/(Bearer\s+)[A-Za-z0-9._~+/-]{8,}=*/gi, '$1***')
    .replace(/(["']?(?:api[_-]?key|apikey|authorization|access[_-]?token|secret[_-]?key)["']?\s*[:=]\s*["']?)[A-Za-z0-9._~+/-]{8,}/gi, '$1***');
}

const log = (...a) => {
  let tail = '';
  try {
    tail = a.map((x) => {
      if (typeof x === 'string') return x;
      try { return JSON.stringify(x); } catch { return String(x); }
    }).join(' ');
    fileLog(redactSecrets(`${new Date().toISOString()} ${tail}`));
  } catch { /* ignore */ }
  try { LOGGER(...a); } catch {}
};

// ---------------------------------------------------------------- 持久化（原子写 + 损坏自愈）
// 直接 writeFileSync 覆盖时，掉电/进程被杀会留下半个 JSON；下次启动 JSON.parse 失败就
// 当空表处理 —— 摘除记录会整份丢掉（等于所有失败渠道突然又"可用"，白撞一轮）。
// 这里统一改成"写临时文件再 rename"，并保留一份 .bak 供主文件损坏时回退。

/** 原子写 JSON；backup=true 时先把旧文件留一份 .bak */
function writeJsonAtomic(file, data, { backup = false } = {}) {
  const tmp = `${file}.tmp-${process.pid}`;
  try {
    // 目录可能还没建（首次写、被清理过）：先补目录，否则 writeFileSync 直接 ENOENT，
    // 之后所有 state/model-groups/panel-ui 写盘都失败，面板状态与实际摘除记录全部丢失。
    fs.mkdirSync(path.dirname(file), { recursive: true });
    fs.writeFileSync(tmp, JSON.stringify(data, null, 2));
    if (backup) { try { fs.copyFileSync(file, `${file}.bak`); } catch { /* 首次写没有旧文件 */ } }
    fs.renameSync(tmp, file);
    return true;
  } catch (e) {
    try { fs.unlinkSync(tmp); } catch { /* ignore */ }
    log(`[persist] 写盘失败 ${path.basename(file)}: ${e?.message ?? e}`);
    return false;
  }
}

/** 读 JSON；主文件坏了退回 .bak，再坏退回 .bak2（两代轮转），都坏了返回兜底值 */
function readJsonWithRecovery(file, fallback) {
  for (const p of [file, `${file}.bak`, `${file}.bak2`]) {
    try {
      const v = JSON.parse(fs.readFileSync(p, 'utf8'));
      if (v && typeof v === 'object') return v;
    } catch { /* 下一个 */ }
  }
  return fallback;
}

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

// ------------------------------------------------ 看图：借视觉模型转文字，主模型不变

/**
 * 主模型不支持看图时**不切模型、不改选中项**：临时借一个会看图的模型把图片转写成
 * 文字，塞回原请求继续走主模型。识别请求直接打 adapterStream，绕过 llm/stream，
 * 所以不会递归触发本插件、不会写回会话模型、不会进切换流。
 */
const IMAGE_PROMPT = [
  '把这张图片的全部内容转成文字，供纯文本模型阅读：',
  '1. 完整转写所有可见文字，保留顺序与换行；',
  '2. 表格按行列写成文本；',
  '3. 简要描述界面/截图结构（按钮、输入框、报错位置、图表趋势）；',
  '4. 只写图中真实存在的内容，不要臆造；看不清就标注「不清晰」。',
].join('\n');

const IMG_CACHE_MAX = 120;
const IMG_CACHE_TTL = 10 * 60_000;
const imgTextCache = new Map(); // 附件 key -> { text, by, at }
const VISION_TTL = 60_000;
let _visionCache = { at: 0, list: [] };

/** 消息里是否带图片块 */
function hasImageContent(messages) {
  return Array.isArray(messages) && messages.some((m) => Array.isArray(m?.content) && m.content.some((b) => b?.type === 'image'));
}

/** 图片缓存的键：优先附件 id，其次 sha/url，最后退化成整块序列化 */
function imageKeyOf(block) {
  const a = block?.attachment ?? {};
  return String(a.attachmentId ?? a.sha256 ?? a.id ?? block?.url ?? JSON.stringify(block)).slice(0, 200);
}

/**
 * 给 promise 加超时。**定时器必须在竞速结束后才清**：
 *
 * 旧写法把 `clearTimeout` 放在 `try { return Promise.race(...) } finally {}` 里，
 * 而 `finally` 在 `return` 之前同步执行——于是 setTimeout 刚设好就被清掉，
 * 超时分支永远不会触发。实测挂起的 promise 传进来，300ms 后仍不 reject：
 * 这层保护是死代码。`visionCandidates` 用它兜 `listModels(id)` 的 4 秒，
 * 某渠道目录查询挂住时会无限拖住整条带图请求（识图在 llm/stream 关键路径上）。
 *
 * 现在改在竞速**结果**上挂 `.finally()`：谁先落地才清谁，定时器真正能响；
 * `p` 先赢时同样清掉未触发的定时器，不会留下没人接的 reject（unhandledRejection）。
 */
function withTimeout(p, ms) {
  let t;
  const timeout = new Promise((_, rej) => { t = setTimeout(() => rej(new Error('timeout')), ms); });
  return Promise.race([p, timeout]).finally(() => clearTimeout(t));
}

function orderVision(list, currentProvider) {
  const rank = (c) => (c.provider === currentProvider ? 0 : (c.provider === 'baizhi' ? 1 : 2));
  return [...list].sort((a, b) => rank(a) - rank(b));
}

/**
 * 识图候选的「近期失败」黑名单：`provider::model` → 失效时刻。
 *
 * 为什么要有：`inputModalities` 只说「这个模型**支持**图片」，不代表
 * **你这个账号能用它**。2026-12-07 实测 CodeBuddy 的 `hy4-preview` / `hy3`
 * 在目录里都标着支持图片，但实际回
 * `service info not found` / `not allowed for user type [personal_free]`，
 * 于是每张图都先撞这两个、白等 15 秒 ×2 再放弃 —— 现场就是「4 张图全失败」。
 * 失败过的候选在窗口内跳过，换下一个能用的。
 */
const visionFailedAt = new Map();
const VISION_FAIL_TTL = 10 * 60_000;

/** 引擎目录里能看图的模型：同渠道优先，其次 baizhi，最后任意；60 秒缓存 */
async function visionCandidates(currentProvider) {
  const now = Date.now();
  if (now - _visionCache.at < VISION_TTL) return orderVision(_visionCache.list, currentProvider);
  const llm = llmService();
  if (!llm?.listModels) return [];
  // 顺序查、凑够 5 个就停：别一次并发几十个渠道的 listModels（有的要打网络）。
  // 凑 5 个而不是 3 个，是因为前几个可能账号类型不支持（见 visionFailedAt 注释）。
  const order = [...new Set([currentProvider, 'baizhi', ...Object.keys(PROVIDERS ?? {})])].filter(Boolean);
  const list = [];
  for (const id of order) {
    if (list.length >= 5) break;
    try {
      const ms = await withTimeout(llm.listModels(id), 4000);
      const vision = (ms ?? []).filter((m) => m?.inputModalities?.includes('image'));
      vision.sort((a, b) => (String(b.id).includes('vision') ? 1 : 0) - (String(a.id).includes('vision') ? 1 : 0));
      for (const m of vision) {
        if (list.length >= 5) break;
        // 已经摘除（模型不存在/地区受限/额度）的不当候选
        if (isDead(id, m.id)) continue;
        // 近期识别失败过的不当候选
        const k = `${id}::${m.id}`;
        const bad = visionFailedAt.get(k) ?? 0;
        if (now - bad < VISION_FAIL_TTL) continue;
        list.push({ provider: id, model: m.id });
      }
    } catch { /* 拿不到目录的渠道跳过 */ }
  }
  _visionCache = { at: now, list };
  return orderVision(list, currentProvider);
}

/**
 * 让一个视觉模型读一张图，返回转写文字。
 *
 * 逐个候选尝试，**失败就记账并换下一个**：
 * `inputModalities` 只说明模型支持图片，不代表这个账号能用它
 * （CodeBuddy 的 hy4-preview / hy3 就是典型：目录标着支持，实际回
 * `service info not found` / `not allowed for user type`）。
 * 记账后同一候选 10 分钟内不再被选中（见 visionFailedAt）。
 */
async function describeImage(block, candidates) {
  const llm = llmService();
  if (!llm?.adapterStream) throw new Error('引擎不支持 adapterStream');
  let lastErr;
  for (const c of candidates.slice(0, 4)) {
    const ac = new AbortController();
    const timer = setTimeout(() => ac.abort(), 15_000);
    let text = '';
    try {
      for await (const chunk of llm.adapterStream({
        provider: c.provider,
        model: c.model,
        messages: [{ role: 'user', content: [{ type: 'text', text: IMAGE_PROMPT }, block] }],
        maxTokens: 1600,
        signal: ac.signal,
      })) {
        if (chunk?.type === 'text-delta' && chunk.text) text += chunk.text;
        if (chunk?.type === 'finish' && chunk.reason?.kind === 'error') {
          throw new Error(chunk.reason.failure?.message ?? '识别失败');
        }
      }
      if (text.trim()) return { text: text.trim(), by: c };
      lastErr = new Error('识别模型没有返回文字');
    } catch (e) { lastErr = e; }
    finally { clearTimeout(timer); }
    // 记账：同一模型 10 分钟内不再当识图候选（下次 visionCandidates 会跳过）
    visionFailedAt.set(`${c.provider}::${c.model}`, Date.now());
    _visionCache.at = 0;   // 作废候选缓存，下一张图立即换人
    log(`[image] ${labelOf(c.provider)} / ${c.model} 识图失败：${lastErr?.message ?? ''}`);
  }
  throw lastErr ?? new Error('没有可用的视觉模型');
}

/**
 * 把请求里的图片转成文字，返回新的 messages；主模型不变。
 * 识别失败也不丢图：换成明确说明，让主模型告知用户，而不是静默当成看过。
 */
async function imagesAsText(options) {
  const msgs = options?.messages;
  if (!hasImageContent(msgs)) return null;
  const candidates = await visionCandidates(options.provider);
  const byBlock = new Map();
  let used = null;
  let n = 0;
  let failed = 0;
  for (const m of msgs) {
    for (const b of m?.content ?? []) {
      if (b?.type !== 'image') continue;
      n += 1;
      const key = imageKeyOf(b);
      const hit = imgTextCache.get(key);
      if (hit && Date.now() - hit.at < IMG_CACHE_TTL) { byBlock.set(b, hit.text); used = hit.by; continue; }
      if (!candidates.length) { byBlock.set(b, null); failed += 1; continue; }
      try {
        const r = await describeImage(b, candidates);
        const text = `[图片 ${n}（由 ${labelOf(r.by.provider)} / ${r.by.model} 转写）]\n${r.text}`;
        byBlock.set(b, text);
        used = r.by;
        imgTextCache.set(key, { text, by: r.by, at: Date.now() });
        if (imgTextCache.size > IMG_CACHE_MAX) imgTextCache.delete(imgTextCache.keys().next().value);
      } catch (e) {
        failed += 1;
        byBlock.set(b, null);
        log(`[image] 图片 ${n} 识别失败：${e?.message ?? e}`);
      }
    }
  }
  if (!n) return null;
  const converted = msgs.map((m) => ({
    ...m,
    content: (m?.content ?? []).map((b) => {
      if (b?.type !== 'image') return b;
      const t = byBlock.get(b);
      return { type: 'text', text: t ?? '[图片未能识别。请告知用户这张图没有看清，建议改用支持图片的模型或改用文字描述。]' };
    }),
  }));
  log(`[image] 主模型 ${labelOf(options.provider)} / ${options.model} 不看图 → 转写 ${n} 张（失败 ${failed}）${used ? `，识图 ${labelOf(used.provider)} / ${used.model}` : ''}`);
  return converted;
}

/** 引擎连接服务（用来调 channel-pack 的 provider.status RPC） */
function connectionService() {
  try { return PLUGIN_CTX?.connection ?? PLUGIN_CTX?.get?.('connection', false) ?? null; } catch { return null; }
}

/**
 * 查各渠道的「已接入/已登录」状态（0.1.16）。
 *
 * 判据组合（都走引擎官方接口，不写死渠道名）：
 *   1. channel-pack 的 provider.status → accounts.enabled > 0 = 已接入
 *      （覆盖 CodeArts/WorkBuddy/Qoder/TRAE/Raccoon 等"账号池"渠道）；
 *   2. 不在 channel-pack 账号池里的渠道（如独立插件 QwenWork）→
 *      用 llm.listModels(provider) 兜底：能拿到模型 = 已接入。
 *
 * 结果缓存 30 秒。全部拿不到时返回 null（不误杀任何渠道）。
 */
let _acctStatus = { at: 0, data: null, pending: null };
async function fetchAccountStatus(providers) {
  const now = Date.now();
  if (_acctStatus.data && now - _acctStatus.at < 30_000) return _acctStatus.data;
  if (_acctStatus.pending) return _acctStatus.pending;
  if (!providers.length) return null;
  // 15 秒硬超时竞速（slowfix 2026-12-21）：逐渠道 llm.listModels 兜底里某个渠道
  // 卡住时，不能让整轮刷新无限期挂起——面板账号状态 30 秒一轮全被这一个卡点堵死。
  // 超时后用「已判定部分 + 未判定渠道按已接入」返回（与啥都拿不到时同口径，不误杀）。
  const ACCT_STATUS_TIMEOUT_MS = 15_000;
  _acctStatus.pending = Promise.race([
    (async () => {
      const out = {};
    const llm = llmService();
    const conn = connectionService();
    // ① channel-pack 账号状态
    let statusMap = null;
    if (conn?.rpc?.call) {
      try {
        const controller = new AbortController();
        const timer = setTimeout(() => controller.abort(), 5000);
        let result;
        try {
          result = await conn.rpc.call('/api', 'channel-pack', {
            method: 'provider.status', payload: { providers },
          }, controller.signal);
        } finally { clearTimeout(timer); }
        if (result?.ok === true) statusMap = result.value?.statuses ?? {};
      } catch (e) { log(`[acct] provider.status 失败: ${e?.message ?? e}`); }
    }
    // ② 逐渠道判定
    for (const id of providers) {
      const s = statusMap?.[id];
      if (s && (s.accounts?.total ?? 0) > 0) {
        /**
         * channel-pack 管这个渠道且有账号。
         *
         * ⚠️ **优先看 `authed`，不是 `enabled`**（2026-12-09 修）。
         *
         * `enabled` 只是本地开关：上游吊销 token 后它依然是 true。
         * 只看 `enabled` 会把「账号全失效」的渠道判成可用 ⇒ 切过去再失败一次，
         * 白白消耗一次请求与一次切换机会。这与 credit-expiry 里
         * `autoSwitchLowBalance` 把死号排到首位是同一个根因（只看开关不看登录态）。
         *
         * `authed` = 启用 **且** 凭据可解析、token 未过期，由 channel-pack 的
         * `provider.status` 计算（各渠道用自己的 `expiresAtOf`）。
         *
         * ⚠️ **兼容旧版 channel-pack**：老版本不返回 `authed` 字段。
         * 此时回退到 `enabled`，保持改动前行为 —— 不能因为对方没升级就
         * 把全部渠道判成不可用（那会让所有切换失效）。
         */
        const authed = s.accounts?.authed;
        out[id] = typeof authed === 'number'
          ? authed > 0
          : (s.accounts?.enabled ?? 0) > 0;
      } else if (s && (s.models?.total ?? 0) > 0) {
        // channel-pack 管这个渠道、有模型目录但没账号 → 未接入
        out[id] = false;
      } else if (llm?.listModels) {
        // 不在 channel-pack 账号池（无模型目录）→ 用 listModels 兜底
        try {
          const ms = await llm.listModels(id);
          out[id] = Array.isArray(ms) && ms.length > 0;
        } catch { out[id] = false; }
      } else {
        out[id] = true;   // 啥都拿不到 → 不误杀
      }
    }
    _acctStatus = { at: Date.now(), data: out, pending: null };
    log(`[acct] 已接入 ${Object.values(out).filter(Boolean).length}/${providers.length} 个渠道`);
    if (!globalThis.__acctDiagDone) {
      globalThis.__acctDiagDone = true;
      const td = providers.find((id) => String(id).toLowerCase().includes('today'));
      log(`[acct-diag] today=${td ?? '(不在PROVIDERS)'} 账号判定=${td ? out[td] : '-'} isModelPool=${td ? isModelPool(td) : '-'} loggedIn覆盖=${td ? channelCfg()[td]?.loggedIn : '-'}`);
      log(`[acct-diag] 全部渠道(${providers.length}): ${providers.join(', ')}`);
    }
    return out;
  })().catch(() => null),
    new Promise((resolve) => {
      const t = setTimeout(() => resolve(null), ACCT_STATUS_TIMEOUT_MS);
      if (t.unref) t.unref();   // 落败的定时器不阻止进程退出
    }).then(() => {
      log(`[acct] ${ACCT_STATUS_TIMEOUT_MS / 1000}s 超时：本轮账号状态部分判定，未判定渠道按已接入处理（不误杀）`);
      return null;
    }),
  ]).then((result) => {
    // 竞速超时返回 null：不动 _acctStatus.data（保留上一轮结果），只清 pending
    if (_acctStatus.pending) _acctStatus = { ..._acctStatus, pending: null };
    return result ?? _acctStatus.data;
  });
  return _acctStatus.pending;
}

/** 渠道是否已接入（有启用账号）；状态未知时返回 null（不过滤） */
function isLoggedInProvider(pid) {
  // channels.json 可手动覆盖：{ "<id>": { "loggedIn": true|false } }
  // 用于引擎接口判断不准的渠道（如 Today AI 用自有登录、不在 channel-pack 账号池）
  const ov = channelCfg()[pid]?.loggedIn;
  if (typeof ov === 'boolean') return ov;
  if (!_acctStatus.data) return null;
  return _acctStatus.data[pid] === true;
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

// ---------------------------------------------------------------- 渠道显示名

/** 引擎给出的 provider 配置诊断（预留） */
const PROVIDER_DIAG = new Map();

/**
 * 渠道显示名补充：本机 dsh-go 的 llm.listProviders()/listConfigurableProviders()
 * 都返回空，实际渠道清单以 modelCatalog() 为准（见 syncFromCatalog）。
 * 这里保留接口读取作为补充：别的引擎版本若能返回，就能补上名字。
 */
function engineNames() {
  const llm = llmService();
  if (!llm) { if (!globalThis.__namesDiagDone) { globalThis.__namesDiagDone = true; log('[names-diag] llmService() 返回 null'); } return null; }
  const clean = (v) => String(v ?? '').replace(/\u200b/g, '').trim();
  const map = new Map();
  try {
    const regs = llm.listProviders?.() ?? [];
    const cfgs = llm.listConfigurableProviders?.() ?? [];
    if (!globalThis.__ifaceDiagDone) {
      globalThis.__ifaceDiagDone = true;
      log(`[iface-diag] listProviders=${regs.length} 个, listConfigurableProviders=${cfgs.length} 个, listModels=${typeof llm.listModels}`);
      log(`[iface-diag] listProviders 样本: ${regs.slice(0,5).map(p=>p?.id+':'+p?.name).join(', ')}`);
      log(`[iface-diag] configurable 样本: ${cfgs.slice(0,5).map(p=>p?.provider+':'+p?.declared).join(', ')}`);
    }
    const builtinIds = new Set();
    // configurable 目录：内置供应商（declared=false）排除，插件渠道纳入
    for (const p of cfgs) {
      const id = p?.provider;
      if (!id) continue;
      if (p.declared === false) { builtinIds.add(id); continue; }
      if (!map.has(id)) map.set(id, clean(p.displayName) || id);
    }
    // listProviders（已注册路由）补充名字
    for (const p of regs) {
      const id = p?.id;
      if (!id || builtinIds.has(id)) continue;
      map.set(id, clean(p.name) || map.get(id) || id);
    }
    map.delete(ACCOUNT_PID);
    if (!globalThis.__engineNamesDiagDone) {
      globalThis.__engineNamesDiagDone = true;
      log(`[names-diag] engineNames 共 ${map.size} 个: ${[...map.keys()].join(', ') || '(空)'}`);
      log(`[names-diag] 内置排除 ${builtinIds.size} 个`);
    }
  } catch (e) {
    log('[providers] 引擎读取渠道名失败，回落配置文件:', e?.message ?? e);
    return null;
  }
  return map.size ? map : null;
}

/**
 * 用 App「选择模型」目录补齐 PROVIDERS（0.1.22）。
 *
 * 本机 dsh-go 的 llm.listProviders()/listConfigurableProviders() 都返回空
 * （实测 [iface-diag] 两个都是 0），但 sessionController.modelCatalog() 能列出
 * 所有渠道——这就是 App 实际显示的清单，也是唯一可靠的渠道来源。
 * 引擎注入的渠道（Today AI、QwenWork 等）靠这里进 PROVIDERS。
 */
function syncFromCatalog(catalog) {
  const groups = catalog?.groups;
  if (!Array.isArray(groups)) return 0;
  let added = 0;
  let updated = 0;
  let migrated = 0;
  const addedIds = [];
  for (const g of groups) {
    if (!g?.id) continue;
    const gModels = (g.models ?? []).map((m) => m?.id).filter(Boolean);
    if (!PROVIDERS[g.id]) {
      PROVIDERS[g.id] = {
        provider: g.id,
        label: String(g.name ?? g.id).replace(/\u200b/g, '').trim(),
        models: gModels,
        liveOnly: true,
        fromCatalog: true,
      };
      added++;
      addedIds.push(g.id);
    } else {
      const p = PROVIDERS[g.id];
      if (g.name && !p.labelFromEngine) {
        p.label = String(g.name).replace(/\u200b/g, '').trim();
      }
      // **目录里的模型清单要同步进内存**（0.1.25）：
      // 目录给的是「这个渠道现在有哪些模型」，池的可用模型数、候选池都依赖它。
      // 之前只在新加渠道时取一次，之后目录变了（渠道加/减模型）内存里还是旧的，
      // 面板「N/M 个模型可用」和实际派发用的清单会长期不一致。
      // 只在清单真的变了才写，避免每次都递增 providersVersion 让候选缓存失效。
      if (gModels.length) {
        const cur = (p.models ?? []).filter((m) => m && m !== '*');
        if (cur.length !== gModels.length || cur.some((m, i) => m !== gModels[i])) {
          p.models = gModels;
          updated++;
        }
      }
    }
    // **旧记录迁移**（0.1.25，0.1.25c 收紧）：只给「引擎/插件注入的池渠道」补标记。
    // 目录里也包含配置写的普通渠道（custom-* 等）——对它们标 pool 会把
    // isModelPool 的 state 反推带偏（普通渠道被误判成池、面板分错表）。
    // 判定以 PROVIDERS 为准：liveOnly（引擎注入）或 fromCatalog（目录补进来的）才是池。
    const isInjected = PROVIDERS[g.id]?.liveOnly === true || PROVIDERS[g.id]?.fromCatalog === true;
    if (!isInjected && !PROVIDERS[g.id]) {
      // PROVIDERS 里还没有它（马上会以 fromCatalog 新建，走上面的分支）→ 等新建后再迁
      // 不在此处标，避免把配置渠道误标
    }
    if (isInjected) {
      const gLabel = String(g.name ?? g.id).replace(/\u200b/g, '').trim();
      for (const [k, v] of Object.entries(state)) {
        if (!v || typeof v !== 'object') continue;
        if (!k.startsWith(g.id + '::') && k !== g.id) continue;
        if (v.pool === true) continue;
        v.pool = true;
        v.label = v.label || gLabel;
        migrated++;
      }
    }
  }
  if (added) { providersVersion++; log(`[catalog] 从 App 目录补齐 ${added} 个渠道: ${addedIds.slice(0, 25).join(', ')}`); }
  else if (updated) { providersVersion++; log(`[catalog] 目录模型清单更新 ${updated} 个渠道`); }
  if (migrated) { saveState(); log(`[catalog] 旧摘除记录补池标记 ${migrated} 条`); }
  return added;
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
const TOAST_MS = 15_000;
/** 最近一次服务器下发的原始错误全文（详情展示读它，不自造分类） */
let lastServerError = '';
/** 由原始错误得出的结论（如「余额不足」），长条只播这一句 */
let lastErrorKind = '';
/** 短周期额度的补充提示（如「15 分钟后再试」），跟在结论后面播 */
let lastErrorHint = '';
/**
 * 本轮切换里**第一个有意义的失败**（原文 + 结论）。
 *
 * 为什么要单独留：一次请求可能连着试几十个候选（池内换模型 + 换池），
 * 每次失败都调 setLastError 会把原因覆盖掉——最后常常停在「空流」这种
 * 没信息量的失败上，长条就只显示「已切换 → 某某」，看不到为什么切。
 * 这里保留第一个真实错误（空流这种不算），长条播它。
 */
let firstRealError = '';
let firstRealKind = '';
/** 首个真实错误的短周期提示（如「15 分钟后再试」），与 firstRealKind 同步保留 */
let firstRealHint = '';
/**
 * 按会话隔离的错误上下文（修复：并发会话不再互相覆盖）。
 * sid → { lastServerError, lastErrorKind, lastErrorHint, firstRealError, firstRealKind, firstRealHint }
 * 模块级 lastServerError 等变量保留为「无 sid 时的兜底」，供 failoverStream 直切路径使用。
 */
const errorCtxMap = new Map();
/**
 * 记录一次失败：原文与结论一起存。
 * 结论来自 explain()，它只看服务器下发的 code 与文案；原文留着给面板看细节。
 * @param {number} status HTTP 状态码
 * @param {string} raw 服务器原文
 * @param {boolean} [keepFirst] 是否保留为「本轮首个真实错误」（空流不保留）
 */
function setLastError(sid, status, raw, keepFirst = false) {
  const key = String(sid ?? '');
  let ctx = errorCtxMap.get(key);
  if (!ctx) {
    ctx = { lastServerError: '', lastErrorKind: '', lastErrorHint: '', firstRealError: '', firstRealKind: '', firstRealHint: '' };
    errorCtxMap.set(key, ctx);
  }
  ctx.lastServerError = String(raw ?? '').trim();
  const ex = ctx.lastServerError ? explain(status, ctx.lastServerError) : null;
  ctx.lastErrorKind = ex ? ex.kind : '';
  ctx.lastErrorHint = ex && ex.shortHint ? ex.shortHint : '';
  if (keepFirst && ctx.lastServerError && !ctx.firstRealError) {
    ctx.firstRealError = ctx.lastServerError;
    ctx.firstRealKind = ctx.lastErrorKind;
    ctx.firstRealHint = ctx.lastErrorHint;
  }
  // 同步到模块级兜底（无 sid 的调用方仍能读到）
  lastServerError = ctx.lastServerError;
  lastErrorKind = ctx.lastErrorKind;
  lastErrorHint = ctx.lastErrorHint;
  if (keepFirst) { firstRealError = ctx.firstRealError; firstRealKind = ctx.firstRealKind; firstRealHint = ctx.firstRealHint; }
}

/** 清空本轮的错误记录（新一轮请求开始时调） */
function resetErrors(sid) {
  const key = String(sid ?? '');
  if (key) { errorCtxMap.delete(key); }
  lastServerError = '';
  lastErrorKind = '';
  lastErrorHint = '';
  firstRealError = '';
  firstRealKind = '';
  firstRealHint = '';
}

/**
 * 长条要播的失败原因：优先本轮第一个真实错误；没有就退回最近一次；
 * 再没有就用可读的兜底说法——绝不留空（空长条＝用户看不到任何提示）。
 * 短周期额度会在结论后面补「N 分钟后再试」。
 */
function toastReason(sid) {
  const ctx = errorCtxMap.get(String(sid ?? ''));
  const hint = ctx ? (ctx.firstRealHint || ctx.lastErrorHint) : lastErrorHint;
  const base = ctx
    ? (ctx.firstRealKind ? ctx.firstRealKind
      : ctx.lastErrorKind ? ctx.lastErrorKind
      : ctx.firstRealError ? (chineseKey(ctx.firstRealError) || extractErrorInfo(ctx.firstRealError, 20))
      : ctx.lastServerError ? (chineseKey(ctx.lastServerError) || extractErrorInfo(ctx.lastServerError, 20))
      : '渠道不可用')
    : (firstRealKind ? firstRealKind
      : lastErrorKind ? lastErrorKind
      : firstRealError ? (chineseKey(firstRealError) || extractErrorInfo(firstRealError, 20))
      : lastServerError ? (chineseKey(lastServerError) || extractErrorInfo(lastServerError, 20))
      : '渠道不可用');
  return hint ? `${base} · ${hint}` : base;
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

/**
 * **本条请求的问题**（不是池的问题）：换池也没用，不该把池判死。
 *
 * 实测本机池渠道返回过的这类错误（都是 200/500，不是 400/422，
 * 所以 isParamError 认不出来，会被误当成池级失效）：
 *   - Attachment object is missing.
 *   - Image request maxBytes must be a positive integer.
 *   - 读取图片附件失败（sha256:...）
 *   - This operation was aborted（用户取消）
 */
const RE_REQUEST_SCOPED = /attachment object is missing|maxbytes must be a positive integer|读取图片附件失败|图片附件|image (url|input) .*(invalid|missing)|no image|content (is )?empty|message content .*(empty|required)/i;
function isRequestScopedError(status, text) {
  const t = String(text ?? '');
  if (RE_REQUEST_SCOPED.test(t)) return true;
  // 明确的用户取消：不是池的问题
  if (/this operation was aborted|aborted by (the )?(user|client)|请求已取消/i.test(t)) return true;
  return false;
}

/**
 * **账号级强信号**：一出现就说明这个池的账号整体不可用，整池摘除成立，
 * 立即放行下一个池，不用把该池的模型逐个试完。
 *
 * 判据来自本机实测的池渠道错误原文（两天日志全量统计）：
 *   ① 所有账号均不可用 / 全部账号均被安全策略拦截   → 账号级
 *   ② 登录态已过期（要人工挂小窗）                → 账号级
 *   ③ 未配置凭据（PAT 未填 / 没有登录账号）        → 账号级
 *   ④ 余额不足 / 额度已用尽 / 积分不足             → 账号级
 *   ⑤ 账号被临时限制使用                           → 账号级
 *
 * **模型级与网关级信号一律不在这里**（用户口径 0.1.32）：
 *   - 模型不存在 / API 未发布 → 只说明**这个模型**不行，池里别的模型照样能用；
 *   - 502 / 传输中断 / 上游异常 → 临时故障，逐个模型试，不整池判死。
 * 这两类都只摘当前那一个模型，然后继续试池里的下一个。
 */
const RE_POOL_ACCOUNT_FATAL = [
  /所有账号均(不可用|被)/,            // 所有账号均不可用 / 均被拦截
  /全部账号均/,
  /登录态已过期|请把.*App.*挂小窗/,
  /未配置.*PAT|no signed-in .* account found|请在插件设置里填写/,
  /insufficient balance|余额不足|额度已用尽|积分不足/i,
  /账号已临时限制使用|检测到异常调用/i,
  /**
   * TRAE 的**账号级**限流（4011 / 1005）。
   *
   * 2026-12-20 实测：三个号 × 五个模型 × 两套设备指纹，八个组合全部回
   * `{"code":4011,"message":"We're sorry, your requests have exceeded the rate limit"}`，
   * 而积分 3850、本月消耗 0、订阅有效 —— 是整号被限，换号换模型都无效。
   * 命中就整组放弃：旧行为会把这个池 39 个模型逐个撞完（12-19 一天打了 375 次、
   * 367 次失败），越撞限流越稳。
   */
  /账号级限流|整个账号不可用/,
  /exceeded the rate limit|\(code=1005\)|code=4011|"code":4011/i,
  // pricingUrl / 112 能**抛到本地**，说明渠道池自己已经把该池所有号都标到当日 24:00
  // 且换不出可用号了（否则它在池内就切完号、请求照常成功）。此时整组放行下一个池，
  // 不再把池里其余模型逐个撞一遍。
  /pricingurl|pricing\?client=|112\s*\/\s*model_error/i,
];
/**
 * **账号烧穿、渠道池自己会切号**的原文（2026-12-07 实测）。
 *
 * Qoder 中国版账号积分用完时回 `qoder: {"pricingUrl":"…/pricing?client=qoder"} (112/model_error)`。
 * 渠道池收到它就 `switchAccountOnQuota`：把当前号该模型标到 UTC+8 当日 24:00、
 * 换下一个号重发同一个请求——**同一个模型、换账号，模型没坏**。
 *
 * 所以本地这条绝不能按 `model_error` 去摘模型：摘了以后号切回来也没得用，
 * 而且池里其它模型会被连带撞穿（现场 13:11 两秒内误摘 14 个模型）。
 * 判到这里 → 只切不摘（SOFT_KINDS），让渠道池自己完成换号。
 */
const RE_ACCT_SWITCH_QUOTA = /pricingurl|pricing\?client=|112\s*\/\s*model_error/i;
function isPoolFatalError(status, text) {
  const t = String(text ?? '');
  // 请求本身的问题优先：不能因为请求错了就说池挂了
  if (isRequestScopedError(status, t)) return false;
  /**
   * **模型级**的「所有账号均不可用」不算整池致命。
   *
   * 本机实测 lobsterai 两种文案长得几乎一样，但性质相反：
   *   · `模型 glm-5.4 所有账号均不可用（模型不可见或无访问权限: glm-5.4）`
   *     → 只是**这个模型**你看不到，池里别的模型照常用；
   *   · `模型 deepseek-v4-flash 所有账号均不可用（免费额度已用完，请升级套餐）`
   *     → 额度类，整池都没钱。
   * 前一条如果按整池致命处理，会把整个 LobsterAI 池放行掉、白丢可用模型。
   */
  const modelScoped = /模型不可见|无访问权限|模型不存在|not allowed for|service info not found/i.test(t);
  if (modelScoped) return false;
  return RE_POOL_ACCOUNT_FATAL.some((re) => re.test(t));
}

/** 安全序列化：上游 detail 可能带循环引用，直接 stringify 会抛 TypeError 击穿调用方 */
function safeJson(v) {
  if (v === undefined || v === null) return '';
  try { return JSON.stringify(v); }
  catch { try { return String(v); } catch { return ''; } }
}

/**
 * 长条整句：结论 + 实时渠道名；放得下就静态，放不下交给 scrollWindow 轮播。
 * max = 0 表示不截断（通知里放整句，它没有一屏的限制）。
 */
function fullToast(rec, max = STRIP_MAX) {
  if (!rec) return '';
  if (!rec.provider) return String(rec.text ?? '');
  const why = String(rec.reason ?? '').trim();
  const sameChannel = !!(rec.sameChannel && rec.model);
  const head = why ? `${why} · ` : '';

  // **池内换模型**（用户口径 0.1.32）：显示「池名 · 原模型 → 新模型」，
  // 让人一眼看出**在哪个池里**换了模型。原来只写「换模型 → 新模型」，
  // 用户不知道是哪个渠道在换。
  if (sameChannel) {
    const ch = labelOf(rec.provider) || rec.provider;
    const from = String(rec.fromModel ?? '').trim();
    const to = String(rec.model ?? '').trim();
    const arrow = from && from !== to ? `${from} → ${to}` : to;
    const full = `${head}${ch} · ${arrow}`;
    return max <= 0 ? full : full.slice(0, max);
  }

  // **池 → 池 / 普通渠道 → 普通渠道**：显示「原渠道 → 新渠道」，
  // 两端都写清楚。原来只写目标渠道，看不出从哪个池切过来的。
  const fromCh = labelOf(rec.fromProvider) || rec.fromProvider || '';
  const toCh = labelOf(rec.provider) || rec.provider || '';
  const full = fromCh
    ? `${head}${fromCh} → ${toCh}`
    : `${head}已切换 → ${toCh}`;
  return max <= 0 ? full : full.slice(0, max);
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
/** 同一拍里 markDead/recordSwitch/restore 可能连着调多次：合并成一次推送，避免重复建整页数据 */
let uiRefreshPending = false;
function refreshUi() {
  if (uiRefreshPending) return;
  uiRefreshPending = true;
  const run = () => {
    uiRefreshPending = false;
    for (const fn of [...uiRefreshers]) { try { fn(); } catch { /* 面板已关闭等情况忽略 */ } }
  };
  const t = setTimeout(run, 30);
  if (t.unref) t.unref();
}

/** 长条播一条：只存事实（渠道/模型/原因），名字与文案在渲染时实时生成 */
function showToast(sid, payload) {
  if (!sid) return;
  const rec = typeof payload === 'string' ? { text: String(payload) } : payload;
  toasts.set(String(sid), { ...rec, at: Date.now() });
  log(`[strip] 已登记 sid=${String(sid).slice(0, 8)}… 原因=${rec.reason ?? ''} → ${rec.provider ?? ''}`);
  refreshUi();
  setTimeout(() => {
    const cur = toasts.get(String(sid));
    if (cur && Date.now() - cur.at >= TOAST_MS) { toasts.delete(String(sid)); refreshUi(); }
  }, TOAST_MS + 50);
}

// ---------------------------------------------------------------- 系统通知（0.1.35 起：所有切换一律发）
/**
 * 为什么要有：切换发生在插件内部，用户完全没操作。App 在前台时输入框上方的长条
 * 只在一屏内可见、划走就没了；退到后台或息屏更是谁也看不见。
 * 所以 0.1.35 起**不再区分前台/后台/息屏，所有切换都发通知栏**（用户指定），
 * 让通知栏成为切换记录的唯一权威出口。
 *
 * 怎么发：直连 dsh-go 手机桥（App 自己起的 unix socket），调它的 notify 工具。
 * 通知归属 DSH Go、点一下回到 App 当前会话；不依赖 root，也不改 App 任何文件。
 *
 * 文案结构（用户指定）：
 *   标题 = 项目名称（会话标题，取不到退回工作目录名）
 *   正文 = 两行：错误详情 / 第三行（普通渠道互切、池 → 池：渠道 → 渠道；池内换模型：模型 → 模型）
 */
const NOTIFY_PREF_PATH = path.join(DATA_DIR, 'notify.json');
const ANDROID_PKG = 'io.github.ccch1mneyyy.dsh_app';
const BRIDGE_JSON = '/var/lib/dsh-app/phone/bridge.json';
const ROOT_RUN = path.join(process.env.HOME || '/root', 'rootctl', 'root-run.sh');
/** 同一会话两条通知的最小间隔：一次请求可能连续切好几次，别把通知栏刷满 */
const NOTIFY_MIN_GAP_MS = 30_000;
/** 查询前台/息屏状态用的脚本：一条往返，只读 */
const DEVICE_SCRIPT = "dumpsys power 2>/dev/null | grep -m1 'mWakefulness='\n"
  + "dumpsys activity activities 2>/dev/null | grep -m1 'topResumedActivity'\n";

const notifyLast = new Map();
/**
 * 节流期内的待发通知：sessionId → { rec, timer }。
 *
 * 旧行为：30 秒内第二次切换直接 return（丢弃）——一轮连切 13 个池时，
 * 用户只收到**第一个**中间态通知（比如「A 池 → B 池」），
 * 最终落到哪个池完全看不到。
 *
 * 新行为：节流期内不丢弃，只把待发内容**更新成最新**，到期发一次最新的。
 * 用户看到的永远是最终落点，通知栏也不会被刷满。
 */
const notifyPending = new Map();

function readNotifyPref() {
  try { return { enabled: true, ...(readJsonWithRecovery(NOTIFY_PREF_PATH, {}) || {}) }; }
  catch { return { enabled: true }; }
}
function writeNotifyPref(pref) {
  try { writeJsonAtomic(NOTIFY_PREF_PATH, pref); return true; } catch { return false; }
}
function notifyEnabled() {
  return readNotifyPref().enabled !== false;
}

const MISSING_PATH = path.join(DATA_DIR, 'missed.json');

/** 手机桥不可用时把错过的切换记下来，桥恢复后补发一条，不丢信息 */
/**
 * 补发队列的硬上限（2026-12-09 修）。
 *
 * ## 修的是什么
 *
 * 旧实现有两个叠加缺陷，造成**指数级自我放大**：
 *
 *   1. `drainMissed()` 把积压的 body 拼成一条 `渠道切换提醒（补发 N 条）`，
 *      再交给 `deliverNotify()` 发送；而 `deliverNotify()` 发送失败时会
 *      调 `recordMissed(title, body)` **把这条拼装后的 body 又写回队列**。
 *      ⇒ 每失败一次，队列里就多一条「包含前面所有内容」的记录，体积翻倍。
 *   2. `recordMissed` 没有条数或体积上限，`arr.slice(-6)` 也只限条数不限长度。
 *
 * 实测：`data/missed.json` 膨胀到 **665 MB**、28 条，每条是上一条的两倍
 * （226 MB 的最后一条由 114 MB 的那条拼出来）。手机端每次读写这个文件
 * 都要整份解析，等于持续占用数百 MB 内存并频繁大 IO —— 这正是「发烫、卡顿」
 * 的典型来源，而且没人注意到，因为界面完全正常。
 *
 * ## 现在的约束
 *
 * · 单条 body 截断到 `MISSED_BODY_MAX`（补发内容本身不再无限增长）；
 * · 队列最多 `MISSED_MAX_ITEMS` 条，超出丢最旧的；
 * · **补发消息不再回写入队**（见 `drainMissed` 里的 `fromDrain` 标记）——
 *   这是切断指数放大的关键。
 */
const MISSED_BODY_MAX = 4_000;
const MISSED_MAX_ITEMS = 50;

/**
 * @param fromDrain 这条记录是不是「补发本身失败了」产生的。
 *                  是则直接丢弃：补发内容已经在队列里（原来的记录还留着），
 *                  再存一份只会让下次补发的内容翻倍。
 */
function recordMissed(title, body, fromDrain = false) {
  if (fromDrain) {
    log('[notify] 补发失败，保留原积压，不把补发内容再入队（防指数膨胀）');
    return;
  }
  try {
    const arr = readJsonWithRecovery(MISSING_PATH, []) || [];
    const text = String(body ?? '');
    arr.push({
      title: String(title ?? ''),
      body: text.length > MISSED_BODY_MAX ? `${text.slice(0, MISSED_BODY_MAX)}…` : text,
      at: Date.now(),
    });
    // 超上限丢最旧的：补发是为了「不漏掉最近的切换」，几十条之外没价值
    const kept = arr.length > MISSED_MAX_ITEMS ? arr.slice(-MISSED_MAX_ITEMS) : arr;
    writeJsonAtomic(MISSING_PATH, kept);
    log(`[notify] 已记入补发队列（累计 ${kept.length} 条${kept.length < arr.length ? `，已丢弃 ${arr.length - kept.length} 条最旧` : ''}）`);
  } catch (e) { log('[notify] 记录补发失败:', e?.message ?? e); }
}

let draining = false;
/** 手机桥恢复后把积压的切换合并成一条补发；成功即清空，失败保留待下次 */
async function drainMissed() {
  if (draining) return;
  let arr;
  try { arr = readJsonWithRecovery(MISSING_PATH, []) || []; } catch { return; }
  if (!arr.length) return;
  draining = true;
  /**
   * 只取最近 6 条的 body，并**截断总长**（2026-12-09）。
   *
   * `slice(-6)` 限了条数但没限长度：历史上某条 body 可能已经很大
   * （正是旧版指数膨胀的产物，单条曾达 226 MB），拼起来仍会撑爆通知与内存。
   * 通知栏本来就显示不了几百字，超长内容截断即可。
   */
  const body = arr.slice(-6).map((m) => String(m?.body ?? '')).join('\n').slice(0, MISSED_BODY_MAX);
  const title = `渠道切换提醒（补发 ${arr.length} 条）`;
  try {
    const r = await deliverNotify(title, body, true);
    if (r?.ok) {
      writeJsonAtomic(MISSING_PATH, []);
      log(`[notify] 已补发 ${arr.length} 条错过的切换`);
    } else {
      log('[notify] 补发失败，保留积压待下次');
    }
  } catch (e) { log('[notify] 补发异常:', e?.message ?? e); }
  finally { draining = false; }
}

/** 项目名称：会话工作目录的末级目录名（dsh-go 的工作区标题也是这么来的） */
/** 会话标题（对话列表里显示的那个名字）：读引擎自己写的会话缓存，读不到返回空 */
function sessionTitleOf(sid) {
  if (!sid) return '';
  const file = path.join(DSH_HOME, 'storages', 'session_projcache', 'sessions', `${sid}.json`);
  try {
    const rec = JSON.parse(fs.readFileSync(file, 'utf8'));
    const t = rec?.record?.rows?.title?.val;
    if (typeof t === 'string' && t.trim()) return t.trim();
  } catch { /* 缓存还没写、或格式变了 */ }
  return '';
}

/**
 * 通知标题＝项目名称。
 * 先要会话标题（用户在对话列表里认的就是这个名字，最好找）；
 * 没有标题（新会话还没起名）就退回工作目录的末级目录名。
 */
function projectNameOf(sid) {
  const title = sessionTitleOf(String(sid ?? ''));
  if (title) return title;
  if (!sid) return '';
  try {
    const s = sessionsService();
    const session = s?.get?.(String(sid)) ?? null;
    const cwd = session?.header?.cwd;
    if (typeof cwd === 'string' && cwd) {
      const name = path.basename(cwd);
      if (name) return name;
    }
  } catch { /* 拿不到就算了，标题退成 App 名 */ }
  return '';
}

/**
 * App 是否「看不到」：后台或息屏。true = 该发通知。
 * 0.1.35 起通知路径**不再调用本函数**（所有切换一律发通知栏），保留导出只为兼容旧调用方。
 * 拿不准（root 桥离线、超时、输出没匹配上）时按 true 处理。
 */
function deviceAwayFromApp() {
  return new Promise((resolve) => {
    let out = '';
    let settled = false;
    const finish = (v) => { if (settled) return; settled = true; resolve(v); };
    let child;
    try {
      child = spawn('bash', [ROOT_RUN], { stdio: ['pipe', 'pipe', 'ignore'] });
    } catch { finish(true); return; }
    const timer = setTimeout(() => {
      try { child.kill('SIGKILL'); } catch { /* 已经退出 */ }
      finish(true);
    }, 6000);
    if (timer.unref) timer.unref();
    child.stdout.on('data', (d) => { out += d.toString(); });
    child.on('error', () => { clearTimeout(timer); finish(true); });
    child.on('close', () => {
      clearTimeout(timer);
      const wake = /mWakefulness=(\w+)/.exec(out)?.[1] ?? '';
      const top = /\bu0 (\S+)/.exec(out)?.[1] ?? '';
      if (!wake && !top) { finish(true); return; }              // 桥离线/没输出：保守发
      if (wake && wake !== 'Awake') { finish(true); return; }   // 息屏 / 熄屏（Dozing）
      finish(!top.includes(ANDROID_PKG));                       // 前台不是 DSH Go → 后台
    });
    try { child.stdin.end(DEVICE_SCRIPT); } catch { finish(true); }
  });
}

/**
 * 手机桥刚熄屏那一两秒会自己进入「本轮中断」，回一句
 * 「手机操控被系统中断（熄屏或无障碍断开）」。这不是失败，只是还没稳住：
 * 隔一会儿再发就成了（实测 15 秒后必过）。但守卫状态要手动清提示才放行，
 * 卡住时重试是白等——直接记入补发队列，桥恢复后 drainMissed 补发。
 */
const NOTIFY_RETRY_MS = [2_000, 4_000];
const INTERRUPT_RE = /中断|interrupted|熄屏|无障碍断开/i;

/**
 * @param fromDrain 本次发送是「补发积压」而非新的切换通知。
 *                  失败时**不要**把内容回写队列 —— 队列里的原始记录还在，
 *                  回写只会让下次补发的内容指数膨胀（见 recordMissed 注释）。
 */
async function deliverNotify(title, body, fromDrain = false) {
  // 0.1.35 起不再判断 App 是否在前台/息屏：所有切换都发通知栏
  let last = null;
  for (let attempt = 0; attempt <= NOTIFY_RETRY_MS.length; attempt++) {
    const r = await sendPhoneNotify(title, body);
    if (r.ok) {
      log(`[notify] 已通知 ${title}｜${body}${attempt ? `（第 ${attempt + 1} 次成功）` : ''}`);
      drainMissed(); // 桥通了就把之前错过的补上
      return { ok: true };
    }
    last = r;
    // 只有「熄屏/无障碍造成的本轮中断」值得再等一等，其它原因重试也没用
    if (!INTERRUPT_RE.test(String(r.why ?? ''))) break;
    const wait = NOTIFY_RETRY_MS[attempt];
    if (wait === undefined) break;
    log(`[notify] 手机桥本轮中断，${wait / 1000} 秒后重试（${r.why}）`);
    await new Promise((resolve) => { const t = setTimeout(resolve, wait); if (t.unref) t.unref(); });
  }
  recordMissed(title, body, fromDrain);
  log(`[notify] 没发出去：${last?.why ?? '未知'}（${fromDrain ? '未重入队' : '已记入补发队列'}）`);
  return { ok: false, why: last?.why ?? '未知' };
}

/** 通过 App 的手机桥调 notify 工具；返回 { ok, why } */
function sendPhoneNotify(title, text) {
  return new Promise((resolve) => {
    let cfg;
    try { cfg = JSON.parse(fs.readFileSync(BRIDGE_JSON, 'utf8')); }
    catch (e) { resolve({ ok: false, why: `手机桥未就绪(${e?.code ?? 'read'})` }); return; }
    const target = typeof cfg?.abstract === 'string' && cfg.abstract
      ? { path: '\0' + cfg.abstract }
      : (Number.isInteger(cfg?.tcpPort) && cfg.tcpPort > 0 ? { host: '127.0.0.1', port: cfg.tcpPort } : null);
    if (!target) { resolve({ ok: false, why: '手机桥没有可用地址' }); return; }

    let buf = '';
    let settled = false;
    const sock = net.connect(target);
    const finish = (r) => {
      if (settled) return;
      settled = true;
      try { sock.destroy(); } catch { /* 已关闭 */ }
      resolve(r);
    };
    const timer = setTimeout(() => finish({ ok: false, why: '等手机桥超时' }), 6000);
    if (timer.unref) timer.unref();
    sock.on('connect', () => {
      const send = (o) => { try { sock.write(JSON.stringify(o) + '\n'); } catch { /* 断开 */ } };
      send({ dshPhone: 1, token: String(cfg.token ?? '') });
      send({ jsonrpc: '2.0', id: 1, method: 'initialize', params: {
        protocolVersion: '2024-11-05', capabilities: {}, clientInfo: { name: 'local-channel-failover', version: '1' },
      } });
      send({ jsonrpc: '2.0', method: 'notifications/initialized' });
      send({ jsonrpc: '2.0', id: 2, method: 'tools/call', params: {
        name: 'notify', arguments: { title, text },
      } });
    });
    sock.on('data', (d) => {
      buf += d.toString();
      for (const line of buf.split('\n')) {
        if (!line.trim()) continue;
        let msg;
        try { msg = JSON.parse(line); } catch { continue; }        // 半个包，等下一片
        if (msg?.id !== 2) continue;
        clearTimeout(timer);
        if (msg.error) { finish({ ok: false, why: String(msg.error.message ?? 'error') }); return; }
        // 被拒时把手机桥的原话带出去：调用方要按「熄屏中断」和其它失败区别对待
        const said = (msg.result?.content ?? [])
          .map((c) => (typeof c?.text === 'string' ? c.text : '')).join(' ').trim();
        finish({ ok: msg.result?.isError !== true, why: msg.result?.isError === true ? (said || '手机桥拒绝') : '' });
        return;
      }
    });
    sock.on('error', (e) => { clearTimeout(timer); finish({ ok: false, why: e?.code ?? e?.message ?? 'socket' }); });
    sock.on('close', () => finish({ ok: false, why: '手机桥断开' }));
  });
}

/** 一行化：多行、连续空白折成单个空格，超长截断——通知只给三行，不能让内容自己折行 */
function notifyLine(text, max = 0) {
  const t = String(text ?? '').replace(/\s+/g, ' ').trim();
  if (!max || t.length <= max) return t;
  return `${t.slice(0, Math.max(1, max - 1)).trimEnd()}…`;
}

/**
 * 通知文字（标题＝项目名；正文两行；系统只给三行可见，所以不能再多）：
 *   渠道插件能否走dshgo通知        ← 第一行（标题）：自动识别的项目名/会话标题
 *   余额不足                       ← 第二行：错误详情（切换原因，没原因不占位）
 *   免费Token → 签到－魔塔          ← 第三行：渠道 → 渠道
 *
 * 第三行只有两种（用户指定）：
 *   普通渠道 → 普通渠道、渠道池 → 渠道池  → 渠道 → 渠道
 *   同一个渠道池内换模型                  → 模型 → 模型
 * 普通渠道与渠道池不互通（buildPool 里 isModelPool 不同直接跳过），不存在跨类切换，
 * 所以没有第三种分支。判据是 provider 是否相同，不看显示名——两个池刚好重名时
 * 仍按渠道切换写。
 */
function notifyBody(rec) {
  if (!rec) return '';
  if (!rec.provider) return notifyLine(rec.text, 120);
  const lines = [];
  const why = notifyLine(rec.reason, 40);
  if (why) lines.push(why);
  const fromChannel = notifyLine(labelOf(rec.fromProvider) || rec.fromProvider, 24);
  const toChannel = notifyLine(labelOf(rec.provider) || rec.provider, 24);
  const fromModel = notifyLine(rec.fromModel, 24);
  const toModel = notifyLine(rec.model, 24);
  const modelLine = fromModel && toModel && fromModel !== toModel ? `${fromModel} → ${toModel}` : '';
  const sameProvider = !!fromChannel && String(rec.fromProvider ?? '') === String(rec.provider ?? '');
  if (sameProvider) {
    // **渠道池内换模型**（用户口径 0.1.32）：渠道名没变，但要说清是**哪个池**在换，
    // 否则用户只看到「原模型 → 新模型」，不知道发生在哪个渠道里。
    // 第三行写「池名 · 原模型 → 新模型」；只换模型没换渠道时也保留这个形态。
    const poolName = notifyLine(toChannel || fromChannel, 16);
    if (modelLine) lines.push(poolName ? `${poolName} · ${modelLine}` : modelLine);
  } else if (fromChannel && toChannel) {
    // 普通渠道互切、渠道池 → 渠道池：第三行写渠道，两端都写清楚
    lines.push(`${fromChannel} → ${toChannel}`);
  }
  return lines.join('\n');
}

/**
 * 切换成功时调一次：**一律发通知栏**（0.1.35 起，不再看前台/后台/息屏）。
 * 节流仍然保留：同一会话 30 秒内连切多次只推最终落点，避免一次请求刷满通知栏。
 * 整个过程异步、不 await，不阻塞 llm/stream（切换本身已经在关键路径上了）。
 */
function maybeNotifySwitch(sid, rec) {
  try {
    if (!notifyEnabled()) return;
    const key = String(sid || '');
    const now = Date.now();
    const body = notifyBody(rec);
    if (!body) return;

    // 节流期内：不丢弃，只把待发内容更新成最新（一轮连切多个池时最终落点才对）
    const pending = notifyPending.get(key);
    if (pending) { pending.rec = rec; return; }

    const since = now - (notifyLast.get(key) ?? 0);
    if (since < NOTIFY_MIN_GAP_MS) {
      const wait = NOTIFY_MIN_GAP_MS - since;
      const slot = { rec, timer: null };
      notifyPending.set(key, slot);
      slot.timer = setTimeout(() => {
        notifyPending.delete(key);
        // 到期发**最后一次**的落点，不是第一次的中间态
        const last = slot.rec;
        if (!last) return;
        const b = notifyBody(last);
        if (!b) return;
        notifyLast.set(key, Date.now());
        const title = notifyLine(projectNameOf(key), 30) || '渠道自动切换';
        log(`[notify] 节流合并后发出最终落点｜${notifyLine(b, 60)}`);
        void deliverNotify(title, b).catch((e) => log('[notify] 异常:', e?.message ?? e));
      }, wait);
      if (slot.timer.unref) slot.timer.unref();
      log(`[notify] 节流期内，${Math.round(wait / 1000)} 秒后合并发最终落点`);
      return;
    }

    notifyLast.set(key, now);
    // 标题＝自动识别的项目名，正文两行：错误详情 / 渠道或模型变化，正好三行
    const title = notifyLine(projectNameOf(key), 30) || '渠道自动切换';
    const t = setTimeout(() => {
      void deliverNotify(title, body).catch((e) => log('[notify] 异常:', e?.message ?? e));
    }, 0);
    if (t.unref) t.unref();
  } catch (e) { log('[notify] 调度异常:', e?.message ?? e); }
}

/**
 * 把会话的 model/selection 改成实际服务渠道。
 * App 的模型选择器与输入框胶囊据此实时跟随（会话投影 modelSelection.next）。
 * 只在「实际渠道 ≠ 用户原本选择」时写，避免无谓事件；写失败按 150/300ms 重试两次。
 */
function reflectSelection(options, cand) {
  const sid = options?.sessionId;
  if (!sid) { log('[reflect] 请求里没有 sessionId，跳过回写'); return; }
  // 池内换模型也算「变了」：按原始模型名比较，不做 modelKey 归一。
  // 归一会把同一模型的不同写法（如 GLM-5.2 / glm-5.2）当成没变，导致长条与系统通知都不发。
  const same = cand.provider === options.provider && String(cand.model ?? '') === String(options.model ?? '');
  served.set(String(sid), { provider: cand.provider, model: cand.model, label: labelOf(cand.provider), at: Date.now() });
  refreshUi(); // 面板立刻显示真实渠道，不等轮询
  if (same) return;

  // 长条：显示简化结论（余额不足/今日额度用完/密钥失效…），不播服务器原文长句
  // 用 toastReason()：优先本轮第一个真实错误，不会被后续空流覆盖成空
  const why = toastReason(sid);
  const rec = {
    provider: cand.provider,
    model: cand.model,
    // 通知里要写「原来点的模型 → 换到的模型」，长条用不到这两个字段，一起存着不额外算
    fromProvider: options.provider,
    fromModel: options.model,
    reason: why,
    sameChannel: cand.provider === options.provider,
  };
  showToast(sid, rec);
  // App 在后台或息屏时补一条系统通知：标题＝项目名，正文＝错误详情 / 渠道 → 渠道（池内换模型写模型 → 模型）
  maybeNotifySwitch(sid, rec);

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
// 探测本身判不了（引擎没 adapterStream、渠道没注册、没有模型名）时的复查间隔。
// 以前这种情况被当成"仍然耗尽"处理，short 策略就每 15 分钟静默顺延一次，
// 渠道永远回不了池、日志里也看不出为什么（2026-12-09 灵犀躺了一整天）。
const INCONCLUSIVE_RETRY_MS = 30 * 60_000;
/**
 * 池内空流不再有「连击阈值」（0.1.32）。
 *
 * 旧逻辑：连续 3 个模型空流 → 判定整池失效、放弃该池剩余候选。
 * 实测本机空流是成片出现的（WorkBuddy 32 连空流、Qoder 6/7/20 连空流），
 * 所以旧逻辑确实能省时间——但代价是**整个池被误判**：
 * 池里模型来自不同上游，一个模型没内容不代表其它模型也不行，
 * 剩下的模型根本没被试过就被放弃。
 *
 * 现在口径：空流 = 摘掉**当前这个模型**，池里剩下的模型继续一个一个试。
 * 只有账号级信号（余额不足/登录态过期/所有账号不可用）才整池摘除。
 */
/**
 * 池组内的并发上限（0.1.12）。
 *
 * 池内本来是「一次把该池多个模型并发发出去」。但池级失效信号（所有账号不可用、
 * 登录态过期、未配置凭据…）一旦出现，**同池其它并发请求的结果已经没意义了**——
 * 池已经判死，剩下的请求纯属浪费。
 *
 * 实测：不限并发时，池 A 的 10 个模型被分批发完（6+4），白等好几秒；
 * 限到 2 之后，池级信号出现时最多只浪费 2 个请求，其余立刻放弃。
 *
 * 取 2：够快（池正常时两个模型并发探测），又不会像并发 6 那样一次浪费 6 个请求。
 */
const POOL_GROUP_CONCURRENCY = 2;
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
      // 保留 catalog / 引擎注入的渠道（liveOnly）：loadProviders 只读配置，
      // 直接覆盖会把「选择模型」目录补进来的 Today AI 等渠道清掉。
      const injected = {};
      for (const [id, p] of Object.entries(PROVIDERS)) {
        if (p?.liveOnly || p?.account || p?.fromCatalog) injected[id] = p;
      }
      PROVIDERS = loadProviders();
      Object.assign(PROVIDERS, injected);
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
  // DeepSeek Account（0.1.14）：引擎内置账号渠道，被 engineNames 排除在渠道池外，
  // 但它是真实可用的渠道，要作为**普通渠道**纳入（channels.json 已标 pool:false）。
  // 面板与余额巡检都要它，所以显式补进 PROVIDERS。
  if (!PROVIDERS[ACCOUNT_PID]) {
    PROVIDERS[ACCOUNT_PID] = {
      provider: ACCOUNT_PID, label: 'DeepSeek Account',
      models: ['deepseek-chat'], liveOnly: false, account: true,
    };
    providersVersion++;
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
    if (ms.length) {
      p.models = ms;
      // 清单变了 → 候选缓存必须失效（缓存键带 providersVersion）。
      // 不递增的话，会拿到「清单还是 ['*'] 通配」时算出的旧候选：
      // 目标模型名还是起点渠道的（切到 Loomy 却带着 Qoder 的 qfmodel），必然失败。
      providersVersion++;
      log(`[models] ${labelOf(pid)} 本次请求读到 ${ms.length} 个模型`);
    }
    else log(`[models] ${labelOf(pid)} 本次请求没有返回模型`);
    return ms;
  } catch (e) {
    log(`[models] ${labelOf(pid)} 本次请求读取失败: ${e?.message ?? e}`);
    return [];
  }
}

/**
 * 显示名：引擎最新值 → 配置值 → 摘除记录里存过的历史名字 → id。
 * 最后那层是为了通知：引擎目录（modelCatalog）刚启动时还没补进来，
 * 这时 PROVIDERS 里只有配置渠道，池渠道会退化成 workbuddy / codearts 这种 id；
 * 而 state.json 里存着上次摘除时记下的中文名（WorkBuddy (国际版) 等），拿它顶上。
 */
const labelFallbackCache = new Map();
let labelFallbackVersion = -1;
const labelOf = (id) => {
  const p = PROVIDERS[id];
  if (p?.label) return p.label;
  if (!id) return id;
  if (labelFallbackVersion !== stateVersion) { labelFallbackCache.clear(); labelFallbackVersion = stateVersion; }
  const hit = labelFallbackCache.get(id);
  if (hit) return hit;
  let name = state?.[id]?.label || '';
  if (!name) {
    for (const k of Object.keys(state ?? {})) {
      if (k.startsWith(id + '::') && state[k]?.label) { name = state[k].label; break; }
    }
  }
  if (name) { labelFallbackCache.set(id, name); return name; }
  return id;
};
syncProviders(true);

/**
 * 把所有候选池的模型清单拉到手（建候选之前调用）。
 *
 * 为什么必须先拉：池渠道是引擎注入的，配置里没有模型清单。
 * 没拉过清单的池，models 停在 ['*'] 通配，于是 modelNameFor 会原样返回
 * **起点渠道的模型名**——从 Qoder 切到 Loomy，却把 Qoder 的 qfmodel 发给 Loomy，
 * Loomy 不认识这个模型，必然失败。
 *
 * 代价：每个池一次 listModels（引擎本地调用，不打网络）。
 * ensurePoolModels 内部有缓存（拉到就存 p.models），同一进程内不会重复拉。
 */
async function ensurePoolCatalogs(startProvider) {
  const ids = Object.keys(PROVIDERS).filter((id) => isModelPool(id));
  // 起点池优先（它马上要用），其余池按需
  const ordered = startProvider && ids.includes(startProvider)
    ? [startProvider, ...ids.filter((id) => id !== startProvider)]
    : ids;
  for (const id of ordered) {
    try { await ensurePoolModels(id); } catch (e) { log('[models] 拉清单失败:', e?.message ?? e); }
  }
}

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
  const g = readJsonWithRecovery(GROUPS_PATH, null);
  return g && typeof g === 'object' ? { auto: {}, user: {}, ...g } : { auto: {}, user: {} };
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
  if (!writeJsonAtomic(GROUPS_PATH, payload)) log('[groups] 写盘失败，见 persist 日志');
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

/**
 * **短周期额度**：上游明确说了「几分钟/几小时后恢复」，不是「明天 0 点」。
 *
 * 2026-12-07 实测：WPS 灵犀的智点耗尽后只冷却 **15 分钟**
 * （`lingxi-shim.js` 的 CREDIT_COOLDOWN_MS = 15 * 60_000），
 * 但它的报错文案「灵犀智点额度已用完」不含任何「今日/次日」字样，
 * 判成 daily → 摘到**次日 00:00**，白摘 10 小时 45 分钟；
 * 用户实际等 5 分钟就能再用，插件却把整条灵犀按死了。
 *
 * 判据：文案里出现明确的分钟/小时恢复时长，或出现「冷却/稍后可用/重试」类
 * 短周期措辞 ⇒ 按该时长回池（分钟级），不再按自然日。
 */
const SHORT_QUOTA_MIN_MS = 2 * 60_000;      // 下限 2 分钟：太短会反复重撞
const SHORT_QUOTA_MAX_MS = 60 * 60_000;     // 上限 1 小时：超过就该按日算了
const DEFAULT_SHORT_QUOTA_MS = 15 * 60_000; // 没给时长时的兜底（与灵犀 shim 的 15 分钟一致）
const RE_QUOTA_MINUTES = /(?:约|大约|需要|还需|预计)?\s*(\d{1,3})\s*(分钟|分|min|minutes?)/i;
const RE_QUOTA_HOURS = /(?:约|大约|需要|还需|预计)?\s*(\d{1,2}(?:\.\d)?)\s*(小时|hour|hours?|h\b)/i;
const RE_QUOTA_SHORT_WORD = /冷却|稍后可用|稍后恢复|过会|一会儿|重试即可|短期/i;

/**
 * 只解析「上游明确说了多久」的时长，不做自然日否决。
 * 超过 1 小时返回 0（那种多半是按自然日结算的每日额度，交给 daily）。
 */
function explicitQuotaMs(raw) {
  const t = String(raw ?? '');
  if (!t) return 0;
  let ms = 0;
  const mh = t.match(RE_QUOTA_HOURS);
  if (mh) ms = Number(mh[1]) * 3600_000;
  const mm = t.match(RE_QUOTA_MINUTES);
  if (mm) {
    const v = Number(mm[1]) * 60_000;
    ms = mh ? ms + v : v;
  }
  if (ms <= 0) return 0;
  return ms > SHORT_QUOTA_MAX_MS ? 0 : Math.max(ms, SHORT_QUOTA_MIN_MS);
}

/**
 * 从错误文案里解析「多久恢复」；返回 0 表示「按自然日算」。
 *
 * ⚠️ **默认必须是 0**（按自然日），不能兜底成某个短时长：
 * 2026-12-07 踩过 —— 原来这里写 `|| fallbackMs > 0 ? fallbackMs : 0`，
 * 而 fallbackMs 默认 15 分钟，于是**任何**额度类文案（每日额度、签到额度、
 * 订阅套餐……）全被判成「15 分钟后回池」，整个额度体系被降级成分钟级，
 * 渠道被反复重撞。只有「上游明确给了时长」或「文案明确是短周期冷却」才走 short。
 *
 * @param {string} raw 上游原文
 * @param {number} [fallbackMs] **仅当**文案命中短周期措辞时使用的时长（默认 15 分钟）
 */
function shortQuotaMs(raw, fallbackMs = DEFAULT_SHORT_QUOTA_MS) {
  const t = String(raw ?? '');
  if (!t) return 0;
  // 有「明天/次日/每日」这类自然日措辞时，优先按日处理（别被「10 分钟」误导）
  if (/今日|今天|每日|每天|次日|明日|明天|零点|0\s*点|00:00/i.test(t)) return 0;
  const explicit = explicitQuotaMs(t);
  if (explicit > 0) return explicit;
  // 只有文案本身说了「冷却/稍后恢复」这类短周期措辞才兜底；
  // 仅仅因为它是个额度错误，不构成短周期的理由
  return RE_QUOTA_SHORT_WORD.test(t) ? fallbackMs : 0;
}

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
// 上下文超长：本机实测 codearts 回 `Prompt length exceeds: the prompt length 334290 mu…`
const RE_CONTEXT = /context[_ ]?(length|window)|maximum context|too many tokens|token.{0,12}(exceed|limit)|prompt (is too long|length exceeds|too long)|input is too long|上下文|超出.{0,4}(长度|上限|最大)|(提示|prompt).{0,10}(过长|超出|超长)/i;
/**
 * 参数错误。
 *
 * 本机实测的真实形态（2026-12-07）：
 *   - `developer is not one of ['system', 'assistant', 'user', 'tool']`
 *     （上游对 role 取值有白名单，我们发了它不认识的 role）
 *   - `invalid request: ...`
 * 这两类都是**这条请求**自己的问题，换渠道也没用——判 pass 原样回给用户看，
 * 不要摘模型、也不要白切一圈。
 */
const RE_PARAM = /invalid[_ ]?(request|param|argument)|bad[_ ]?request|unprocessable|参数(错误|无效|不合法)|字段.{0,4}(错误|缺失)|is not one of|not one of \[|unsupported (role|parameter|value)|must be one of/i;
const RE_CONTENT = /content[_ ]?(policy|filter|moderation)|sensitive[_ ]?content|safety[_ ]?(block|filter)|review[_ ]?reject|审核|敏感|违规|涉黄|风险控制|risk[_ ]?control/i;
/**
 * 模型不存在 / 不可用。
 *
 * ⚠️ 2026-12-07 自检发现老写法有真实漏洞：`model[_ ]?(...|does[_ ]?not[_ ]?exist|...)`
 * 要求 `model` 与 `does not exist` **紧邻**，而上游实际文案是
 * `The model "gpt-9" does not exist`（中间隔着模型名）→ 判不出来 →
 * 落到兜底 pass → 每条消息重撞同一个坏模型。
 * 现在把「模型名」当可选的中间段：`model` 与关键字之间允许出现引号/标识符等。
 * 同时补上中文与常见变体。
 */
const RE_MODEL = new RegExp([
  // 关键字在前：Unsupported model / unknown model / invalid model / no such model
  String.raw`(unsupported|unknown|invalid|no[ _-]?such|missing)[ _-]?model`,
  // 关键字在后：model "x" does not exist / model not found / model unavailable
  String.raw`model[^.]{0,40}?(not[ _-]?found|unavailable|does[ _-]?not[ _-]?exist|not[ _-]?exist|not[ _-]?available|doesn'?t[ _-]?exist)`,
  String.raw`no available channel for model`,
  // 中文：**只认明确的「不存在」措辞**。
  //
  // ⚠️ 2026-12-15 实测事故：老写法含 `模型.{0,12}(不存在|不可用|未开通|不支持|暂未)`，
  // 而渠道聚合自造的文案「灵犀模型或参数不可用（http 403）：…用户未实名认证」
  // 正好命中「模型…不可用」→ 被误判成「模型不存在」→ 248 个候选模型被逐个撞，
  // 面板通知显示成「模型不存在 · WPS 灵犀 → QwenWork」，真实原因却是账号未实名认证。
  //
  // 收紧为**不含裸「不可用」**的明确措辞；「不可用/不支持」由 RE_MODEL_UNUSABLE
  // （模型级不可用）单独承接，两者都不该被泛化文案带偏。
  String.raw`未知模型`,
  String.raw`模型.{0,12}(不存在|未开通|未发布|已下线|已关闭)`,
  String.raw`(不存在|找不到).{0,6}模型`,
].join('|'), 'i');
/**
 * **账号未实名认证**（2026-12-15 新增）。
 *
 * 现场：WPS 灵犀回 HTTP 403 + `40331 用户未实名认证`。渠道聚合的适配器为了
 * 避免把 403 误判成登录态失效，把这类 403 一律改写成「灵犀模型或参数不可用」
 * 并强行压成 404（`local-credit-expiry/lib/gateway/lib/adapters/lingxi.js`），
 * 于是上游的真实语义（账号级限制）在下游完全丢失。
 *
 * 这里按**上游原文**恢复判断：命中即判账号级故障 → 摘整条渠道 + 通知用户去实名，
 * 而不是「模型不存在」把整池模型逐个撞一遍。
 */
const RE_UNVERIFIED = /未实名认证|未实名|实名认证(?:未通过|失败|未完成)|real[\s_-]?name[\s_-]?(?:not|un)[\s_-]?verified|40331/i;
/**
 * **模型级不可用**（用户口径 0.1.32：不能用就摘掉，但只摘这一个模型，不摘整池）。
 *
 * 这些原文都只说明**这个模型**在这个上游用不了，池里其它模型照样能用：
 *   - Unsupported model xxx / model_error            → 上游没有这个模型
 *   - The API does not exist or has not been published → API 没发布
 *   - 模型已在网关中关闭: xxx                        → 网关把这个模型关了
 *   - 当前仅支持配置模型: a、b、c                     → 只认白名单里的模型
 *   - 该模型暂不可用，请换一个模型                     → 上游自己说不可用
 *   - Model xxx does not support image input          → 这个模型不支持图片
 *   - 不支持图片输入 / 能力未知时不冒险丢图             → 同上
 */
const RE_MODEL_UNUSABLE = /unsupported model|model_error|does not exist or has not been published|模型已在网关中关闭|当前仅支持配置模型|该模型暂不可用|unknown model|invalid model|model[_ ]?not[_ ]?exist|模型.{0,6}(已关闭|未开通|未发布)|暂未发布|no such model|模型不可见|无访问权限|not allowed for user type|service info not found/i;
const RE_AUTH = /invalid[_ ]?api[_ ]?key|api[_ ]?key[_ ]?(invalid|expired|revoked)|authentication|unauthorized|invalid[_ ]?token|token[_ ]?(expired|invalid)|密钥|令牌|未授权/i;
const RE_ACCOUNT = /account.{0,12}(disabled|suspended|banned|deactivat|locked)|封禁|封号|冻结|停用|已禁用|风控|账户异常/i;
/**
 * 地区/权限受限。
 *
 * 本机实测还有两类「这条渠道对本机不可用」的形态，一并归到这里：
 *   · `This service only supports Codex CLI, Claude Code and Gemini`
 *     （OpenMinds：只认特定客户端，其它一律拒）
 *   · `This provider needs a ChatGPT login with plan access.`
 *     （OpenAI Sign-in：本机没有对应套餐）
 */
const RE_REGION = /region|geo[_ ]?(block|restrict)|country.{0,10}(not|unsupported)|地区|不支持.{0,6}(地区|区域)|permission[_ ]?denied|not allowed|no permission|无权限|未开通权限|需要\s*GitHub\s*授权|requires?\s*(github\s*)?auth|star.{0,6}仓库|only supports?\s+[\w ,]+|needs? a?\s*\w*\s*login with plan|plan access|requires? (a )?(paid )?plan/i;
const RE_CONCURRENCY = /concurren|并发|同时(请求|调用)/i;
/**
 * 限流类措辞。
 *
 * ⚠️ 中文「限流」两个字必须单列：2026-12-07 实测
 * `CodeBuddy：模型 hy4flash-free 的可用账号均在限流中，最近一个将于…恢复`
 * 命中不了原来那套词（只有「冷却/请稍后/稍后再试/请求过于频繁」），
 * 于是落到兜底 pass → 长条和通知全显示「原因未给出」，
 * 用户看到的是一串无意义切换、不知道是在等限流。
 */
const RE_RATE = /rate[_ ]?limit|too[_ ]?many[_ ]?requests|throttl|retry[_ ]?after|冷却|请稍[候后]|稍后再试|请求过于频繁|free quota window|均在限流|限流中|限流|正在限流|排队中|稍后恢复|将于.{0,20}恢复|繁忙/i;
const RE_OVERLOAD = /overload|capacity|server[_ ]?(busy|error|unavailable)|upstream[_ ]?(error|connect)|服务.{0,6}(繁忙|过载|不可用)|上游.{0,4}(错误|异常)/i;
// 网络类：本机实测 openminds 回的是裸 `Connection error.`（不带任何 errno）
const RE_NETWORK = /ECONNREFUSED|ECONNRESET|ETIMEDOUT|ENOTFOUND|EAI_AGAIN|EPIPE|EHOSTUNREACH|ENETUNREACH|getaddrinfo|certificate|CERT_|SSL|TLS|handshake|socket hang up|fetch failed|network|timeout|timed out|connection (error|refused|reset|closed|aborted)|connect(ion)? failed|连接(失败|超时|被拒|中断)|证书|网络/i;

/**
 * **模型饱和** ≠ 限流。
 *
 * 上游「模型服务当前繁忙，请稍候」对应讯飞的业务码 **14003 模型饱和**
 * （`channel-pack` 里 `MODEL_SATURATION_BUSINESS_CODE`），含义是该模型这会儿
 * 算力/并发被占满，跟这个账号被限频没有关系。
 *
 * ⚠️ 这句话里带「繁忙」和「请稍候」，会先命中 `RE_RATE` 被判成「限流冷却」，
 * 于是整组 `pool:xxx` 被跳过 —— 实测 2026-12-23 17:30~19:22 Loomy 全系
 * 9 个模型同秒同文案，日志里却全显示「限流冷却」，把饱和误读成了风控。
 * 这里单列一条，排在 `RE_RATE` 之前：饱和只让本轮换模型，不走限流口径。
 */
const RE_SATURATION = /模型(?:服务)?(?:当前)?繁忙|请求量饱和|model\s+busy|currently\s+saturated|模型饱和/i;

/**
 * 判定一次失败怎么处理。顺序即优先级，越靠前越需要先排除。
 * @returns {{action:'switch'|'switchTemp'|'pass', kind:string, scope:'channel'|'model', policy:'daily'|'sticky'|'cooldown', reason:string}}
 */
function classify(status, text, _providerLabel) {
  const raw = String(text ?? '');
  // **状态码回填**：引擎派发/原生流失败时，failure 对象常常不带 HTTP 状态（调用方
  // 传的是 classify(0, …)），于是 402 的「额度或套餐不支持」判不进额度分支，
  // 退化成「原因未给出」→ 每条新消息重撞整池十几个模型（今天 46 次）。
  // 上游文案里带 `HTTP 402` 这种字样的，直接把它当状态码用。
  if (!status) {
    const sm = raw.match(/HTTP\s+(\d{3})/);
    if (sm) status = Number(sm[1]);
  }
  const codes = [...errorCodes(raw)];
  const hit = (re) => re.test(raw) || codes.some((c) => re.test(c));
  const mk = (action, kind, scope, policy) => ({ action, kind, scope, policy, reason: raw.slice(0, 160) });

  // ① 换模型、换渠道都解决不了的：原样回给对方
  // 429 是限流语义（上游常回 "insufficient available tokens" 之类），
  // 会被 RE_CONTEXT 的 token.{0,12}(exceed|limit) 误判成上下文超长，这里排除掉。
  if (hit(RE_CONTEXT) && status !== 429) return mk('pass', '上下文超长', 'channel', 'sticky');

  // ② 模型级：内容审查 / 模型不存在 / 不可用 → 只摘模型（原逻辑）
  if (hit(RE_CONTENT)) return mk('switch', '内容审查', 'model', 'cooldown');
  // **账号烧穿、渠道池会自己切号**（pricingUrl / 112/model_error / 套餐不支持）：
  // 模型没坏，是**当前这个账号**没钱了——渠道池收到这个回包会自己换下一个号
  // 重发同一个模型。这里绝不能判成「模型不可用」去摘模型（摘了号切回来也没得用，
  // 现场：13:11 两秒内被误摘 14 个 qodercn 模型）。只切不摘。
  if (RE_ACCT_SWITCH_QUOTA.test(raw) || codes.some((c) => RE_ACCT_SWITCH_QUOTA.test(c))) {
    return mk('switchTemp', '账号已切号', 'model', 'cooldown');
  }
  /**
   * **账号未实名认证**（2026-12-15 新增）。
   *
   * 必须排在 RE_MODEL **之前**：上游原文「用户未实名认证（40331）」本身不含
   * 「模型」字样，但渠道聚合的适配器把它包成了「灵犀模型或参数不可用」，
   * 会被 RE_MODEL 的「模型…不可用」命中。收紧后的 RE_MODEL 已不含裸「不可用」，
   * 但这里仍要**独立优先**判断。
   *
   * ⚠️ **只摘模型，不摘池**（用户口径 2026-12-15）：
   * 渠道池里有的模型可以用，未实名的只影响这一个「渠道×模型」组合。
   * 所以 scope 给 'model' —— 与「模型不存在」「模型不可用」同一处置，
   * 池里其它模型照常留在候选里。
   */
  if (RE_UNVERIFIED.test(raw)) return mk('switch', '账号未实名', 'model', 'sticky');
  if (hit(RE_MODEL)) return mk('switch', '模型不存在', 'model', 'cooldown');
  // 模型级不可用：只摘这一个模型（用户口径 0.1.32「不能用的模型直接摘除掉」）。
  // 排在 RE_MODEL 之后：更明确的「不存在」结论优先。
  if (hit(RE_MODEL_UNUSABLE)) return mk('switch', '模型不可用', 'model', 'cooldown');
  // **请求与模型能力不匹配**（本次带了图/超长上下文，模型不支持）：
  // 这是**这一次请求**的问题，模型本身没坏——摘掉它会让后续纯文本请求也用不了。
  // 判成可恢复（只切不摘），换模型即可。
  if (/does not support image input|不支持图片输入|does not support (image|vision)|image input (is )?not supported/i.test(raw)) {
    return mk('switchTemp', '模型能力不匹配', 'model', 'cooldown');
  }
  // 推理档位不兼容：模型不支持指定档位 → 只切不摘（switchTemp）
  if (/推理档位|reasoning[\s_]*(effort|level)|does not support.*(effort|reasoning)|不支持此推理|不支持.*推理/i.test(raw)) {
    return mk('switchTemp', '推理档位不兼容', 'model', 'cooldown');
  }

  if (hit(RE_PARAM)) return mk('pass', '参数错误', 'channel', 'sticky');

  // ③ 渠道级硬失败：摘整条，等人工处理
  if (hit(RE_ACCOUNT)) return mk('switch', '账号受限', 'channel', 'sticky');
  if (hit(RE_AUTH) || status === 401) return mk('switch', '密钥失效', 'channel', 'sticky');

  // ④ 临时性失败：只换，不摘（过一会儿自己会好）
  // scope 统一 'model'：临时故障是「这个模型这次没赶上」，不是整条渠道的毛病。
  // 留成 channel 级会让面板把整条渠道标红（虽然 isRecoverableFailure 会拦住不落盘）。
  if (hit(RE_CONCURRENCY)) return mk('switchTemp', '并发超限', 'model', 'cooldown');
  // **模型饱和必须先于限流判**（见 RE_SATURATION 注释）：
  // 「繁忙 / 请稍候」同时命中 RE_RATE，排在后面就永远是「限流冷却」。
  if (hit(RE_SATURATION)) return mk('switchTemp', '模型饱和', 'model', 'cooldown');
  if (hit(RE_RATE)) return mk('switchTemp', '限流冷却', 'model', 'cooldown');
  if (status === 429 || status === 408) return mk('switchTemp', '限流冷却', 'model', 'cooldown');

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
    /**
     * **上游给了明确时长时，时长优先于「每日」措辞**（2026-12-07）。
     *
     * 反例：「额度已用尽，15 分钟后自动恢复」——`/额度.*恢复/` 会让
     * dailyWording 成立，于是按到次日 0 点，白摘十几个小时。
     * 上游既然说了几分钟就按它说的来（超过 1 小时的显式时长
     * explicitQuotaMs 返回 0，那种仍按自然日）。
     */
    const explicitMs = explicitQuotaMs(raw);
    if (explicitMs > 0) {
      return {
        action: 'switch', kind, scope: 'channel', policy: 'short',
        reason: raw.slice(0, 160),
        shortUntil: Date.now() + explicitMs,
        shortMs: explicitMs,
      };
    }
    // 真·账户余额：要人工充值，不能自动回池
    if (isBalance && !dailyWording) {
      return { action: 'switch', kind, scope: 'channel', policy: 'sticky', reason: raw.slice(0, 160) };
    }
    if (dailyWording) {
      return { action: 'switch', kind, scope: 'channel', policy: 'daily', reason: raw.slice(0, 160) };
    }
    /**
     * 到这里说明：**上游没给任何明确恢复时长**，也没说是余额/充值。
     *
     * 默认按「每日额度」处理（次日 0 点回池）——这是原来的行为，也是安全的方向：
     * 判早了最多让渠道明天再试一次，判晚了会让整条渠道消失一整天。
     *
     * 只有文案**自己说了**是短周期（冷却 / 稍后恢复 / N 分钟后），才走 short：
     * 灵犀智点就是这种 —— 它实际只冷却 15 分钟
     * （`lingxi-shim.js` 的 CREDIT_COOLDOWN_MS），按 daily 摘到次日 00:00
     * 等于白摘十几个小时。
     */
    const shortMs = shortQuotaMs(raw, 0);
    if (shortMs > 0) {
      return {
        action: 'switch', kind, scope: 'channel', policy: 'short',
        reason: raw.slice(0, 160),
        shortUntil: Date.now() + shortMs,
        shortMs,
      };
    }
    return { action: 'switch', kind, scope: 'channel', policy: 'daily', reason: raw.slice(0, 160) };
  }
  // ⑤b **账号级强信号**（所有账号均不可用 / 登录态过期 / 未配置 PAT / 账号临时限制）：
  // 这类原文只说明**整条渠道**的账号坏了，逐模型试没有意义——必须整条摘 + 放弃整组。
  // 以前只在 isPoolFatalError 里单查，classify 判 pass → handleFailure 的 switch 分支进不去，
  // 放弃整组永远不触发，池里 15 个模型被逐个撞完才切下一个池（2026-12-08 实测）。
  // 放在额度分支之后：额度类文案（余额不足/积分不足）由 ⑤ 按额度策略细分，不在这里截住。
  if (RE_POOL_ACCOUNT_FATAL.some((re) => re.test(raw))) return mk('switch', '账号不可用', 'channel', 'sticky');
  // ⑥ 权限/地区（403 常见的另一种含义，放在额度之后，避免把额度误判成权限）
  if (hit(RE_REGION) || status === 403) return mk('switch', '地区受限', 'channel', 'cooldown');

  // ⑦ 上游过载 / 网络抖动
  if (status >= 500 && status <= 599 || hit(RE_OVERLOAD)) return mk('switchTemp', '上游过载', 'model', 'cooldown');
  if (hit(RE_NETWORK)) return mk('switchTemp', '网络故障', 'model', 'cooldown');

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
    if (st === 429 || /rate[\s_-]*limit|too[\s_-]*many|throttl|冷却|请稍[候后]|稍后重试|服务.{0,6}繁忙|繁忙/i.test(text)) kind = '限流冷却';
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
  // **账号未实名认证**（2026-12-15）：面板要直说「去实名」，不能显示成模型问题
  if (RE_UNVERIFIED.test(text)) kind = '账号未实名';

  const until = kind === '限流冷却' ? recoveredAt(text) : '';
  /**
   * **短周期额度的到期提示**：告诉用户「N 分钟后再试」，别让人干等一整天。
   *
   * 现场：灵犀智点只冷却 15 分钟，报错文案里没有任何时长，
   * 面板只显示「额度耗尽」+ 一句看不出何时能用的说明 ——
   * 用户明明 5 分钟就能用，却以为要等到明天。
   */
  let shortHint = '';
  if (v.policy === 'short') {
    const ms = v.shortMs ?? shortQuotaMs(text);
    const min = Math.max(1, Math.round(ms / 60_000));
    shortHint = `${min} 分钟后再试`;
  }
  return { kind, code: primaryCode(codes) || (st ? String(st) : ''), until, shortHint, action: v.action, scope: v.scope, policy: v.policy };
}

// ---------------------------------------------------------------- 摘除状态

let state = readJsonWithRecovery(STATE_PATH, {});
if (!state || typeof state !== 'object' || Array.isArray(state)) state = {};
// 摘除状态版本号：buildPool 结果缓存的失效依据。任何 state 变更最终都会走 saveState，
// 在这里递增最不容易漏（state 改了不落盘的话，重启就丢了，本来也不该存在）。
let stateVersion = 0;

/**
 * state 条数上限：摘除记录只会增不会减（sticky 永远留着），长期跑下去 state.json
 * 会慢慢变大，面板每拍都要全量遍历。超过上限时按"最久没动过"淘汰非粘性记录。
 */
const STATE_MAX_ENTRIES = 200;
function pruneState() {
  const keys = Object.keys(state);
  if (keys.length <= STATE_MAX_ENTRIES) return false;
  const rest = keys.filter((k) => state[k]?.policy !== 'sticky');
  rest.sort((a, b) => (state[a]?.at || 0) - (state[b]?.at || 0));
  let removed = 0;
  while (rest.length && keys.length - removed > STATE_MAX_ENTRIES) {
    delete state[rest.shift()];
    removed += 1;
  }
  return removed > 0;
}

/**
 * 写盘节流：一轮竞速里 6 个候选同时失败会连着调 6 次 saveState，
 * 每 40ms 合并成一次落盘。stateVersion 仍然同步递增（池缓存靠它失效），
 * 面板读的也是内存里的 state，所以节流对行为无影响，只是少几次同步 IO。
 */
let stateSaveTimer = null;
let stateSaveDirty = false;
function flushState() {
  if (stateSaveTimer) { clearTimeout(stateSaveTimer); stateSaveTimer = null; }
  stateSaveDirty = false;
  pruneState();
  // **两代备份轮转**（0.1.25）：原来只有一份 .bak——若掉电发生在"写坏了主文件、
  // 又用坏文件覆盖了 bak"之后，两份全坏。现在 bak 写成功后才轮转 bak→bak2，
  // 任何时刻至少有一份上一个已知良好版本可回退。
  try {
    const bak = `${STATE_PATH}.bak`, bak2 = `${STATE_PATH}.bak2`;
    if (fs.existsSync(bak)) { try { fs.copyFileSync(bak, bak2); } catch { /* 轮转失败不影响写主文件 */ } }
  } catch { /* ignore */ }
  writeJsonAtomic(STATE_PATH, state, { backup: true });
}
const saveState = () => {
  stateVersion++;
  _deadCache = new Map();   // state 变了，isDead 缓存全部失效
  try { checkDeadView(); } catch { /* 视图对账失败不影响状态 */ }
  if (stateSaveTimer) { stateSaveDirty = true; return; }
  stateSaveTimer = setTimeout(() => {
    stateSaveTimer = null;
    if (stateSaveDirty) stateSaveDirty = false;
    flushState();
  }, 40);
  if (stateSaveTimer.unref) stateSaveTimer.unref();
};

const stateKey = (pid, model) => (model ? `${pid}::${modelKey(model)}` : pid);
const normKey = (pid, model) => stateKey(pid, model);

/** 次日 0 点的时间戳（本地时区） */
function nextMidnight(from = Date.now()) {
  const d = new Date(from);
  d.setHours(24, 0, 5, 0); // 次日 00:00:05，留一点余量
  return d.getTime();
}

/**
 * 只摘真正不能用的；能用的/临时可恢复的一律不摘（用户口径，0.1.31）。
 *
 * 背景：限流、并发、网络抖动、上游过载、空流、推理档位不兼容这类失败，
 * 渠道本身是好的，过一会儿就恢复。以前也写 state 摘除记录，导致：
 *   - scnet 被限流 → 30 秒冷却摘除 → 回池 → 又限流 → 又摘，反复刷屏；
 *   - meoo 空流 → 连续 3 次整池摘除 → 回池 → 又空流，循环。
 * 现在这些只让本轮切换跳过该候选，不落盘、不进面板、不设冷却，
 * 下一轮请求照常从原渠道开始试，能不能用交给上游当次回答。
 *
 * 只有「真正不能用、必须人工/签到/充值才能恢复」的才摘：
 * 余额耗尽、账户受限、密钥失效、地区受限、额度耗尽（真实）、内容审核、模型不存在。
 */
function isRecoverableFailure(pid, model, verdict) {
  const kind = String(verdict?.kind ?? '').trim();
  const reason = String(verdict?.reason ?? '').trim();
  const text = String(verdict?.reasonText ?? '').trim();

  // 明确的临时/可恢复类别：一律不摘
  const SOFT_KINDS = [
    '限流冷却', '并发超限', '上游过载', '上游故障', '网络故障',
    // 上游该模型算力被占满（14003）：过一会儿自己会好，模型没坏，只切不摘。
    '模型饱和',
    '临时不可用', '推理档位不兼容', '原因未给出', '上游拒绝',
    '模型能力不匹配',   // 本次请求带了图/超长上下文，模型不支持：模型没坏，摘了会影响后续请求
    // 渠道池收到它会自己换下一个账号重发同一个模型，**模型没坏、池也没坏**：
    // 摘模型会让号切回来后没得用（用户口径：切账号，不要摘）。
    '账号已切号',
  ];
  if (SOFT_KINDS.includes(kind)) return true;

  /**
   * **上下文超长 / 参数错误**：这次请求自己的问题，跟渠道和模型无关。
   *
   * 摘掉它等于「用户发了一次超长输入，这个模型就永久不可用了」—— 现场
   * 自检发现 `上下文超长` 会被判成「摘」，明显错误。一律只切不摘。
   */
  if (kind === '上下文超长' || kind === '参数错误') return true;

  /**
   * **空流**（上游 200 但没产出内容）：`classify` 对它返回 pass、kind 为空，
   * 下面按 kind 的分支全都走不到，最终落到 `return false` = 摘除。
   * 但空流是最典型的临时抖动（用户口径：空流只切不摘，否则连续三次空流
   * 就把整条池摘了，实测 meoo 就这么循环过）。这里按原文兜一层。
   */
  if (/产出内容|空流|no content|empty response|content 为空/i.test(reason + ' ' + text)) return true;

  // **模型级不可用**：上游明确说这个模型用不了（Unsupported model / model_error /
  // API 未发布 / 网关已关闭 / 只支持白名单模型…）。这类**必须摘掉**，
  // 否则每条消息都要重撞同一个坏模型（实测百智云的 mimo-v2-flash 被反复撞了十几轮）。
  // 摘的是「这个模型」，不是整条渠道——池里其它模型照常用。
  if (kind === '模型不可用') return false;
  if (kind === '模型不存在') return false;

  // 额度耗尽里有一类是「空流/没有产出内容」冒充的 —— 空流是临时的，不摘。
  // 真实的额度耗尽（签到/充值/余额）才摘。
  if (kind === '额度耗尽' || kind === '额度不足') {
    if (/产出内容|空流|no content|empty response/i.test(reason + ' ' + text)) return true;
    // 限流原文被误归到额度耗尽时也放行
    if (/rate.?limit|too many|throttl|maximum limit/i.test(reason + ' ' + text)) return true;
    return false; // 真实额度耗尽 → 摘
  }

  // 上游过载/限流的原文兜底（kind 没写清但原文是限流类）
  if (/rate.?limit|too many requests|throttl|maximum limit|request entity too large|please try again later|服务.*不可用|service.*unavailable/i.test(reason + ' ' + text)) return true;

  return false;
}

function markDead(pid, model, verdict) {
  /**
   * **渠道级「永不摘除」**（`quotaPolicy: 'never'`，2026-12-07 用户口径）。
   *
   * 有些渠道的额度限制是**短周期、频繁波动**的（WPS 灵犀智点：几分钟就能再用），
   * 给它设任何冷却都只会让渠道在最需要的时候消失。这类渠道一律只切不摘：
   * 本轮跳过它、换别的渠道跑完这次请求；下一次请求照常从它开始试，
   * 能不能用完全交给上游当次回答。
   */
  if (channelCfg()[pid]?.quotaPolicy === 'never') {
    /**
     * ⚠️ 「账号未实名」**也不豁免** never（2026-12-15 用户口径：只摘模型，不摘池）。
     *
     * 未实名判成 scope='model' ⇒ 摘的是「渠道×模型」这一个组合，
     * 池里其它模型照常可用。never 渠道的用户口径是「只切不摘」，
     * 这里保持一致：never 渠道一律不落盘，只在本轮跳过它。
     */
    log(`[no-dead] ${labelOf(pid)}${model ? ' × ' + model : ''} ${verdict?.kind ?? ''}（渠道配置 never，只切不摘）`);
    return;
  }
  // 只摘真正不能用的；临时可恢复的只切不摘，不写 state、不设冷却、不进面板
  if (isRecoverableFailure(pid, model, verdict)) {
    log(`[no-dead] ${labelOf(pid)}${model ? ' × ' + model : ''} ${verdict?.kind ?? ''}（可恢复，只切不摘）`);
    return;
  }
  // **渠道池兜底：只摘模型、永不整池摘除**（2026-12-06 用户确认）。
  // 万一上游调用方漏改，直接传了 (池, null, scope:channel)，这里拦下来：
  // 池没有具体模型可摘时宁可只切不摘，也绝不写一条「整池摘除」记录让整个池消失。
  if (isModelPool(pid) && (model === null || model === undefined)) {
    log(`[no-dead] ${labelOf(pid)} 渠道池无具体模型 → 只切不摘，不整池摘除`);
    return;
  }
  // 渠道池：任何 verdict 都强制按模型级记录（scope 归 model）。
  if (isModelPool(pid) && verdict && verdict.scope !== 'model') {
    verdict = { ...verdict, scope: 'model' };
  }
  const now = Date.now();
  // 渠道额度策略覆盖：上游文案骗人时按渠道配置纠正恢复方式
  // （如某渠道回 "insufficient balance" 其实是每日免费额度刷新，没有充值入口）
  const cfg = channelCfg()[pid] ?? {};
  const ov = cfg.quotaPolicy;
  if ((ov === 'daily' || ov === 'sticky')
    && (verdict.policy === 'daily' || verdict.policy === 'sticky')
    && /余额|积分|额度/.test(String(verdict.kind || ''))) {
    if (verdict.policy !== ov) verdict = { ...verdict, policy: ov };
  }
  /**
   * **渠道级短周期冷却**（`quotaShortMinutes`，单位分钟）。
   *
   * 有些渠道的额度是**分钟级冷却**，但报错文案里一个时长都不给 ——
   * 灵犀智点就是典型：shim 内部只冷却 15 分钟
   * （`lingxi-shim.js` 的 CREDIT_COOLDOWN_MS = 15 * 60_000），
   * 文案「灵犀智点额度已用完」看不出时长，按 daily 摘到次日 00:00 = 白摘十几个小时。
   *
   * ⚠️ 不靠猜文案：只在**渠道配置里显式写明**时才启用，默认行为仍是 daily。
   * 写了它，这个渠道的额度类失败一律按该时长回池（余额类仍按 sticky 走人工）。
   */
  const shortMin = Number(cfg.quotaShortMinutes)
  if (Number.isFinite(shortMin) && shortMin > 0
    && /余额|积分|额度/.test(String(verdict.kind || ''))
    && !isBalanceKind(verdict.kind)) {
    verdict = {
      ...verdict,
      policy: 'short',
      shortUntil: now + shortMin * 60_000,
      shortMs: shortMin * 60_000,
    };
  }
  // 同一渠道 10 分钟内被审核挡两次以上：不是这条输入的问题，是渠道本身在拒，
  // 升级成整条渠道摘除，别再让用户在同一个渠道上来回撞。
  // **但渠道池例外**：池只摘模型、永不整条摘（2026-12-06 用户确认），所以池渠道
  // 即使命中内容审查连击，也保持模型级，不把 model 清成 null。
  if (verdict.kind === '内容审查' && !isModelPool(pid)) {
    const repeated = Object.values(state).some((v) => v.provider === pid && v.kind === '内容审查' && now - (v.at || 0) < 10 * 60_000);
    if (repeated) { model = null; verdict = { ...verdict, scope: 'channel' }; }
  }
  const key = stateKey(pid, model);
  const prev = state[key] ?? state[pid];
  const rawText = redactSecrets(verdict.reasonText ?? verdict.reason ?? '');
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
    // **池标记 + 渠道名随记录一起落盘**（0.1.25）：
    // 渠道可能从 App 目录里消失（重装插件、改了配置、引擎没就绪），
    // 只靠内存里的 PROVIDERS 判断「这是不是池」就会漏判——记录被当成普通渠道，
    // 面板里就不列它了。落盘这两个字段后，面板能独立还原「被摘的池」。
    pool: isModelPool(pid),
    label: labelOf(pid),
    reason: verdict.reason,
    reasonText: rawText,  // 服务器原始错误，面板展开看细节就靠它
    at: prev?.at ?? now,
    retryAt:
      verdict.shortCooldown ? now + POOL_TEMP_COOLDOWN_MS
        : verdict.policy === 'short'
          ? (prev?.retryAt && prev.retryAt > now ? prev.retryAt : (verdict.shortUntil ?? now + 15 * 60_000))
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

  // **渠道池不做「模型全试过 → 整条摘除」的推断**（用户口径 0.1.32）：
  // 池里模型多、来自不同上游，「这个模型不行」完全不代表「池里其它模型也不行」。
  // 旧逻辑在这里把整条池摘掉，等于「一个模型坏了 → 整个池消失」。
  // 现在只保留**逐模型**记录：坏掉的模型被摘掉，好的模型继续留在池里可用。
  // 只有账号级信号（余额不足/登录态过期/所有账号不可用…）才整条摘除，
  // 那条路径走 deadTarget() 把 model 置空，落到下面的整池清理分支。
  // 空流整池摘除（markDead(pid, null, …)）也走这里：同样清模型级冗余（0.1.25）
  if (isModelPool(pid) && !model && state[pid] && !state[pid].model) {
    let cleaned = 0;
    for (const k of Object.keys(state)) {
      if (k.startsWith(pid + '::')) { delete state[k]; cleaned++; }
    }
    if (cleaned) { saveState(); log(`[dead] ${labelOf(pid)} 整池摘除 → 清理 ${cleaned} 条模型级记录`); }
  }
  refreshUi();
  // 内容审核拦截：立刻用中性内容自检一次，区隔「输入问题」与「渠道问题」
  if (verdict.kind === '内容审查' && model) {
    setTimeout(() => { selfCheckReviewBlock(pid, model, rawText).catch(() => {}); }, 0);
  }
}

/** isDead 结果缓存：目录过滤、候选构建、面板每拍都调它，里面对 state 做 O(n) 同族遍历。
 *  state 只在 saveState 时变，到期回池由时间决定——同一毫秒内重复问同一渠道结果恒定。
 *  缓存按 (pid, model) 键存布尔值，stateVersion 或跨秒后失效，实测省掉绝大部分遍历。 */
let _deadCache = new Map();
let _deadCacheAt = 0;
function isDead(pid, model) {
  const now = Date.now();
  // 跨毫秒即失效（retryAt 判定依赖时间）；state 变更时也失效（见 saveState）
  if (_deadCacheAt !== now) { _deadCache = new Map(); _deadCacheAt = now; }
  const ck = pid + '\u0000' + String(model ?? '');
  const hit = _deadCache.get(ck);
  if (hit !== undefined) return hit;
  const r = _isDeadUncached(pid, model, now);
  if (_deadCache.size > 500) _deadCache.clear();
  _deadCache.set(ck, r);
  return r;
}
function _isDeadUncached(pid, model, now) {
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
  // 配置里的渠道必须有 key；引擎/插件注入的渠道（liveOnly）没有配置，认证交给引擎。
  // 注意判的是 liveOnly（引擎注入），**不是**「是不是池」——
  // 深��账号渠道可以用 channels.json 强制标成普通渠道，它仍是引擎注入的，
  // 没有 apiKey，按「池」来判会把它误杀（普通渠道候选里就不见了）。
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
 * 渠道池的定义（2026-12-06 用户确认口径）：
 * **只有引擎/插件/目录注入的渠道（PROVIDERS 里带 liveOnly / fromCatalog）才是渠道池；
 * 用户自己添加的自定义渠道（custom-* 等配置渠道）一律是普通渠道。**
 *
 * data/channels.json 的 `pool` 布尔可以强制覆盖（保留手动指定能力），但默认严格按
 * 注入标记判定：面板里「群主共享/限额-亿寻/免费Token…」那批是池，
 * 「签到-魔塔/星驰-1300/DeepSeek Account」那批是普通渠道。
 */
function isModelPool(pid) {
  const cfg = channelCfg()[pid];
  // 显式 pool 字段优先，保留强制覆盖能力。
  if (cfg !== undefined && typeof cfg.pool === 'boolean') return cfg.pool;
  // **custom-* 前缀 = 用户在 App 里自己添加的自定义渠道，一律普通渠道**（2026-12-06 确认）。
  // 这类渠道虽被模型目录以 fromCatalog/liveOnly 补进 PROVIDERS，但它们是自建 API 渠道
  // （群主共享 custom-114-28-145-65、星驰-1300 custom-1300 等），不是插件安装的渠道池，
  // 必须在注入标记判断之前排除，否则会被误分到面板「渠道池」那一栏。
  if (typeof pid === 'string' && pid.startsWith('custom-')) return false;
  const p = PROVIDERS[pid];
  // 只有注入的渠道（liveOnly / fromCatalog）才是池。
  if (p && (p.liveOnly === true || p.fromCatalog === true)) return true;
  // 摘除记录里的池标记兜底（渠道已从目录消失时 PROVIDERS 里没有它）。
  const rec = state[pid];
  if (rec?.pool === true) return true;
  for (const v of Object.values(state)) {
    if (v?.provider === pid && v.pool === true) return true;
  }
  // 其余 = 普通渠道。
  return false;
}

/** 余额类结论统一口径：巡检记「余额耗尽」，上游 402 文案记「余额不足」，两者同待遇 */
const isBalanceKind = (k) => k === '余额耗尽' || k === '余额不足';

/**
 * 额度类结论（比余额类宽）：余额/积分/今日额度/额度耗尽都算。
 *
 * 用于**渠道池**的摘除粒度：池里换个号通常还能用（渠道聚合会重排账号顺序），
 * 所以额度类一律不该用 sticky（sticky = 永久摘除，只能人工恢复）。
 */
const isQuotaKind = (k) => isBalanceKind(k)
  || k === '积分不足' || k === '额度耗尽' || k === '额度不足' || k === '今日额度用完';

/**
 * 余额快照读取（**只读**，来自渠道聚合）。
 *
 * 缓存 30 秒：额度类失败在一次竞速里可能连着来好几个，用同一份快照判，
 * 不要每个失败都去读一次磁盘。
 */
let _creditSnapCache = { at: 0, byProvider: null };
function creditSnapshotByProvider() {
  const now = Date.now();
  if (_creditSnapCache.byProvider !== null && now - _creditSnapCache.at < 30_000) {
  return _creditSnapCache.byProvider;
  }
  let doc = null;
  try {
    doc = JSON.parse(fs.readFileSync(CREDIT_SNAPSHOT_PATH, 'utf8'));
  } catch {
    // 文件不存在（渠道聚合没装）或读不出来 ⇒ 查不到，按「不干预」处理。
    _creditSnapCache = { at: now, byProvider: null };
    return null;
  }
  const grants = Array.isArray(doc?.grants) ? doc.grants : [];
  if (grants.length === 0) {
    _creditSnapCache = { at: now, byProvider: null };
    return null;
  }
  /**
 * 汇总成「渠道 → 该渠道下各账号的余额」。
 * 只统计**本轮还活着**的额度：expiresAt 已过去的（当日积分作废）不算。
 */
  const byProvider = new Map();
  for (const g of grants) {
    const source = String(g?.source ?? '');
    const amount = Number(g?.amount);
    if (source === '' || !Number.isFinite(amount) || amount <= 0) continue;
    const expiresAt = Number(g?.expiresAt) || 0;
    if (expiresAt > 0 && expiresAt <= now) continue;
    const accountId = String(g?.accountId ?? '');
    let perAccount = byProvider.get(source);
    if (perAccount === undefined) { perAccount = new Map(); byProvider.set(source, perAccount); }
    perAccount.set(accountId, (perAccount.get(accountId) ?? 0) + amount);
  }
  if (byProvider.size === 0) {
    _creditSnapCache = { at: now, byProvider: null };
    return null;
  }
  _creditSnapCache = { at: now, byProvider };
  return byProvider;
}

/**
 * 这个渠道**还有没有别的号有分**。
 *
 * 用于额度类失败的摘除粒度决策：
 *   · 渠道聚合报了「这个渠道下还有别的号余额 > 0」⇒ 别整条摘，
 *     只摘「渠道×模型」，换号交给渠道聚合（它会重排账号顺序）。
 *   · 报「一个号都不剩」或「查不到」⇒ 整条摘除（保持原行为）。
 *
 * ⚠️ 门槛与渠道聚合一致（10 分，`DSH_MIN_USABLE_CREDIT` 可覆盖）：
 * 0.85 分的号连一次请求都不够，算它「还有分」会导致永远不摘、
 * 每条消息重撞同一个死号 —— 这正是当初要修的那个病。
 *
 * @returns {boolean} true = 还有别的号有分（不该整条摘）
 */
function channelHasOtherCredit(pid, model) {
  const perProvider = creditSnapshotByProvider();
  if (perProvider === null) return false;
  const perAccount = perProvider.get(pid);
  if (perAccount === undefined || perAccount.size === 0) return false;
  const min = (() => {
    const raw = process.env?.DSH_MIN_USABLE_CREDIT;
    if (typeof raw !== 'string' || raw.trim() === '') return 10;
    const n = Number(raw.trim());
    return Number.isFinite(n) && n >= 0 ? n : 10;
  })();
  /**
   * 「别的号」= 不是当前模型刚失败的那个号。
   * 快照里没有账号粒度的失败信息（failover 不知道是哪个号报的 402），
   * 所以只要**该渠道下还有任意一个号余额达门槛**，就认为还有别的号可用。
   */
  for (const amount of perAccount.values()) {
    if (amount >= min) return true;
  }
  return false;
}

/**
 * 摘除目标：**账号级整条摘，模型级只摘这一个**（用户口径 0.1.32）。
 *
 * 池渠道不再一律降级成模型级——那会把「密钥失效 / 账号受限 / 余额不足」
 * 这类账号级故障也压成单模型摘除，池里其它模型被反复重撞。
 *
 * | verdict.scope | 含义                        | 摘除范围        |
 * |---------------|-----------------------------|-----------------|
 * | 'channel'     | 账号级（密钥/账号/余额/额度） | 整条渠道        |
 * | 'model'       | 模型级（不存在/不可用/空流） | 只摘这个模型    |
 *
 * 余额类是账号级，任何渠道都整条摘。
 */
function deadTarget(pid, model, verdict) {
  const pool = isModelPool(pid);
  // **渠道池只摘模型、永不整池摘除**（2026-12-06 用户确认）。
  // 池里模型多，账号级故障（余额/密钥/额度）也只摘当前模型，池本身一直留在候选里；
  // 上一个模型挂了自动试下一个，不会「一个账号坏 → 整池消失」。
  // 没有 model 就没法落到模型级（例如巡检直接传 null）——此时保持原 verdict，
  // 由调用方决定是否跳过整池摘除。
  if (pool) {
    if (model !== null && model !== undefined) {
      /**
       * 池渠道的余额类失败（2026-12-18 解耦）：
       * 池里换个号通常还能用（渠道聚合会重排账号顺序），
       * 所以**不要用 sticky**（sticky = 永久摘除，只能人工恢复）——
       * 降成 cooldown（6 小时后自动探活），期间池里其它模型照常可用。
       * 查不到快照时保持原 policy，不依赖渠道聚合。
       */
      const policy = isQuotaKind(verdict.kind) && channelHasOtherCredit(pid, model)
        ? 'cooldown'
        : verdict.policy;
      return { model, verdict: { ...verdict, scope: 'model', policy } };
    }
    return { model: null, verdict: { ...verdict, scope: 'model' } };
  }
  /**
   * 普通渠道：余额类整条摘，其余按 classify 给的 scope 执行。
   *
   * ⚠️ **例外（2026-12-18 解耦）**：渠道聚合的余额快照说这个渠道**还有别的号有分**
   * ⇒ 不能整条摘。
   *
   * 原来这里是「余额不足 → 整条渠道摘除（sticky，6 小时后才探活）」。
   * 可余额不足往往只是**当前这个号**烧穿了 —— 渠道聚合会把有分的号排到前面，
   * 换个号照样能用。整条摘掉等于把换号权作废：渠道白白消失 6 小时，
   * 而聚合那边明明还有分。
   *
   * 现在降级成「渠道×模型」级（只摘这一个组合），policy 从 sticky 改成 cooldown：
   * sticky 是永久摘除（只能人工恢复），对「换个号就好」的情况太重；
   * cooldown 会在 6 小时后自动探活，期间池里其它模型照常可用。
   *
   * 查不到快照（渠道聚合没装/没采到）⇒ `channelHasOtherCredit` 返回 false
   * ⇒ 保持原来的整条摘除行为，**不依赖渠道聚合也能独立工作**。
   */
  if (isBalanceKind(verdict.kind)) {
    if (model !== null && model !== undefined && channelHasOtherCredit(pid, model)) {
      return { model, verdict: { ...verdict, scope: 'model', policy: 'cooldown' } };
    }
    return { model: null, verdict: { ...verdict, scope: 'channel' } };
  }
  /**
   * 积分不足 / 今日额度用完（池外的普通渠道）：
   * 同上——只要聚合的快照说这个渠道还有别的号有分，就别整条摘。
   * 「今日额度用完」尤其该这样：当日额度是账号级的，换个号就能用。
   */
  if (isQuotaKind(verdict.kind)
    && model !== null && model !== undefined
    && channelHasOtherCredit(pid, model)) {
    return { model, verdict: { ...verdict, scope: 'model', policy: 'cooldown' } };
  }
  return {
    model: verdict.scope === 'model' ? model : null,
    verdict,
  };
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

const _hist = readJsonWithRecovery(HISTORY_PATH, []);
let history = Array.isArray(_hist) ? _hist : [];
function recordSwitch(fromId, toId, reason) {
  // 存 id 不存名字：渠道改名后历史跟着变，不会留死名字
  history.unshift({
    fromId, toId,
    reason: redactSecrets(String(reason ?? '')).slice(0, 100), at: Date.now(),
  });
  if (history.length > 50) history.length = 50;
  writeJsonAtomic(HISTORY_PATH, history);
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
// ---------------------------------------------------------------- 推理档位映射
// 渠道池里各家的档位词不统一：标准的是 off/minimal/low/medium/high/xhigh/max，
// 还有 light/high/extra_high、off/on、none、default 这些别名。
// 直接把用户选的 high 发给它们会被引擎本地校验挡回去，所以切换时按目标模型
// 自己声明的档位挑一个最近的，不支持的模型就不带档位。
const EFFORT_ORDER = ['off', 'minimal', 'low', 'medium', 'high', 'xhigh', 'max'];
// "provider|model" -> { set: Set<string>|null, at: number }
// set=null 表示接口异常（可重试）；set=空集表示接口成功但无档位（不可重试）
const effortSupport = new Map();
const EFFORT_TTL_MS = 5 * 60_000;   // null 结果 5 分钟后重试（引擎目录可能迟到）
function effortCacheKey(provider, model) { return `${provider}|${model}`; }

async function targetEfforts(llm, provider, model) {
  const key = effortCacheKey(provider, model);
  const now = Date.now();
  const hit = effortSupport.get(key);
  /**
   * ⚠️ 空集同样要按 TTL 过期（2026-12-15 修）。
   *
   * 老写法只在 `set === null`（接口异常）时走 TTL，**空集是永久命中**：
   * `hit && (hit.set !== null || now - hit.at < TTL)` ⇒ 一旦缓存了空集就再也
   * 不重查，直到引擎重启。
   *
   * 现场：给千问办公补了 `off/on` 档位声明后，日志仍显示
   * `不支持任何档位，本次不带`——插件启动早期查过一次（那时目录还没就绪）
   * 把空集锁死，之后补的声明永远读不到。功能上还能跑（守卫会去掉档位），
   * 但「补声明」这条治本路径被这个缓存废掉了。
   *
   * 现在 null 与空集共用 TTL，非空集合仍然长期缓存（那是权威结果，没必要反复查）。
   */
  if (hit && hit.set !== null && hit.set.size > 0) return hit.set;
  if (hit && now - hit.at < EFFORT_TTL_MS) return hit.set;
  let set = null;
  try {
    if (typeof llm.resolveModelInfo === 'function') {
      const info = await llm.resolveModelInfo(provider, model);
      const list = info?.reasoning?.efforts;
      if (Array.isArray(list)) set = new Set(list.map((e) => String(e?.id ?? e)));
      else if (info?.reasoning === false) set = new Set();   // 接口成功、明确不支持 → 空集（不再重试）
      // else: 接口成功但没带 efforts 字段 → 也当空集处理（上游不支持档位是常态）
      else set = new Set();
    }
  } catch { set = null; }   // 接口异常 → null，TTL 后重试
  effortSupport.set(key, { set, at: now });
  return set;
}

function mapEffort(want, set) {
  if (!set || set.size === 0) return undefined;
  const w = String(want);
  if (set.has(w)) return w;
  // 别名优先：none≈off，on≈任一非 off，light≈minimal/low，extra_high≈xhigh/max
  if (set.has('none') && (w === 'off' || w === 'none')) return 'none';
  if (set.has('off') && (w === 'off' || w === 'none')) return 'off';
  if (set.has('on') && w !== 'off' && w !== 'none') return 'on';
  if (set.has('light') && (w === 'minimal' || w === 'low')) return 'light';
  if (set.has('extra_high') && (w === 'xhigh' || w === 'max')) return 'extra_high';
  // 其余按标准顺序取距离最近的可选档
  const wi = EFFORT_ORDER.indexOf(w);
  if (wi < 0) return undefined;
  let best = null;
  let bd = Infinity;
  for (const c of set) {
    const ci = EFFORT_ORDER.indexOf(c);
    if (ci < 0) continue;
    const d = Math.abs(ci - wi);
    if (d < bd) { bd = d; best = c; }
  }
  return best ?? undefined;
}

/** 把用户选的档位换成目标模型能接受的档位；不支持档位的模型返回 undefined（不带）。 */
async function adaptOptionsForGoal(llm, options, cand) {
  if (options?.reasoningEffort === undefined) return options;
  const set = await targetEfforts(llm, cand.provider, cand.model);
  if (set === null) return options; // 拿不到能力：保持原样，报错会触发继续切换
  const mapped = mapEffort(options.reasoningEffort, set);
  const goal = `${labelOf(cand.provider)}/${cand.model}`;
  if (mapped === undefined) {
    log(`[options] ${goal} 不支持档位，本次不带（原档位 ${options.reasoningEffort}）`);
    const { reasoningEffort: _drop, ...rest } = options;
    return rest;
  }
  if (mapped !== String(options.reasoningEffort)) {
    log(`[options] 档位映射 ${options.reasoningEffort} → ${mapped}（${goal}，它支持 ${[...set].join('/')}）`);
  } else {
    log(`[options] 档位 ${mapped} 原样发送（${goal}）`);
  }
  return { ...options, reasoningEffort: mapped };
}

/**
 * **统一档位降级**（2026-12-15 新增）。
 *
 * 现场问题：引擎在 `llm.prepareCall()` 里做**本地**档位校验
 * （`@deepseek-ai/dsh-llm` 的 `resolveCallWithInfo`）：模型声明的档位集合里
 * 没有用户选的那档 → 直接抛 `UNSUPPORTED_REASONING_EFFORT`，
 * **请求根本没发到上游**，App 弹出红色「当前模型不支持此推理档位」+「换模型」按钮。
 *
 * 为什么会这样：大量渠道的 adapter 只声明了「这个模型支持思考」，**没声明支持哪些档**，
 * 于是引擎认定它只支持默认档 `off`，用户选的 `high` 一律非法。
 * 受影响的实测样本（见 failover 日志 `[options] … 不支持档位`）：
 *   QwenWork/qwenwork-intl 全系（flash/pro/glm-5.3/glm-5.4/kimi-k3.1-pro/minimax-m4/
 *   qwen3.8-flash/qwen4-max/step-5/qwork-auto/qwork-advanced/qwork-ultimate…）、
 *   TRAE 全系、Qoder 全系、Loomy 的 seedance 系列、MiniMax Code 的 M2.7 系列、
 *   LobsterAI、WorkBuddy、CodeBuddy（腾讯）…合计 100 组、297 次。
 *
 * 本插件其实**早就能算出**目标模型支持哪些档（`targetEfforts` + `mapEffort`），
 * 但那只用在**切换流**里（`dispatchChannel` / `streamChannel` 内部），
 * **原生路径**（当前选中的模型直接命中、不发生切换）从来没调用过 ——
 * 于是「插件知道答案，却没在原地用」。
 *
 * 本函数把两件事合一：
 *   1. **就地降级**：目标模型不支持用户选的那档 → 换成它支持的最近一档；
 *      一个档都不支持 → **去掉档位**（不带 reasoningEffort 走模型默认）。
 *      这样引擎本地校验直接放行，请求照常发出，App 也不会弹红字。
 *   2. **不吞错**：拿不到能力清单（`set === null`，接口异常）→ 原样返回，
 *      由引擎照常抛错，避免把真问题静默掉。
 *
 * @param {object} llm 引擎 llm 服务
 * @param {object} config 引擎 prepareCall 的 config（含 provider/model/reasoningEffort）
 * @returns {Promise<object>} 降级后的 config（不改原对象）
 */
async function downgradeEffort(llm, config) {
  if (!config || config.reasoningEffort === undefined) return config;
  const provider = config.provider;
  const model = config.model;
  if (!provider || !model) return config;
  const set = await targetEfforts(llm, provider, model);
  if (set === null) return config;              // 拿不到能力：不动，让引擎照常报错
  if (set.size === 0) {
    // 这个模型**一个档位都不支持**（adapter 声明了 reasoning 但 efforts 为空，
    // 或压根没声明 reasoning）：去掉档位，让引擎按模型默认走。
    // ⚠️ 注意 set.size===0 时 mapEffort 也返回 undefined，两条路殊途同归。
    log(`[effort] ${labelOf(provider)}/${model} 不支持任何档位，本次不带（原档位 ${config.reasoningEffort}）`);
    const { reasoningEffort: _drop, ...rest } = config;
    return rest;
  }
  const mapped = mapEffort(config.reasoningEffort, set);
  if (mapped === undefined) {
    log(`[effort] ${labelOf(provider)}/${model} 不支持档位 ${config.reasoningEffort}（可用：${[...set].join('/') || '无'}），本次不带`);
    const { reasoningEffort: _drop, ...rest } = config;
    return rest;
  }
  if (mapped !== String(config.reasoningEffort)) {
    log(`[effort] ${labelOf(provider)}/${model} 档位降级 ${config.reasoningEffort} → ${mapped}（可用：${[...set].join('/')}）`);
    return { ...config, reasoningEffort: mapped };
  }
  return config;
}

/**
 * **给引擎的 `prepareCall` 装档位降级守卫**（2026-12-15 新增）。
 *
 * 引擎在 `prepareCall` 里做**本地**档位校验：模型声明的档位集合不含用户选的那档
 * → 抛 `UNSUPPORTED_REASONING_EFFORT`，请求根本没发到上游，App 弹红字 +「换模型」。
 * （`@deepseek-ai/dsh-llm` 的 `resolveCallWithInfo`）
 *
 * 这里把引擎的 `prepareCall` 包一层：先按目标模型**实际支持**的档位把 config 降级
 * （换成最近一档，或一个都不支持时去掉档位），再交给引擎做校验。
 * 于是：
 *   · 请求能正常发出 → 用户看到的是「模型按它能支持的档位思考」，不是一条红字；
 *   · 不支持任何档位的模型 → 去掉档位，走模型自身默认思考行为；
 *   · 拿不到能力清单时**不改** config → 引擎照常报错，不静默吞掉真问题。
 *
 * 同时包 `stream`：那是引擎不带 prepareCall 的第二条派发路径，
 * 它在内部自己解析模型信息并做本地档位校验 —— 用**缓存**做同步降级兜底。
 *
 * ⚠️ 只包**这两个方法**，不动引擎其它行为；装过一次不重复装（防重复包装）。
 * ⚠️ 引擎实例被冻结时（`Object.isFrozen`）装不上 —— 那就退回让引擎报错，
 *    不硬改（硬改会抛 TypeError 把整个插件带崩）。
 */
let effortGuardInstalled = false;
function installEffortGuard(llm) {
  if (!llm || effortGuardInstalled) return false;
  if (typeof llm.prepareCall !== 'function') return false;
  if (Object.isFrozen(llm)) {
    log('[effort] 引擎 llm 服务已冻结，装不上档位守卫（引擎本地校验仍会拦）');
    return false;
  }
  const original = llm.prepareCall;
  const originalStream = typeof llm.stream === 'function' ? llm.stream : null;
  const self = llm;
  try {
    self.prepareCall = async function (config, signal, configure, recallOrigin) {
      try {
        const downgraded = await downgradeEffort(self, config);
        if (downgraded !== config) {
          // ⚠️ 引擎在 prepareCall 之后会断言 `proposedConfig.reasoningEffort`
          //    与 selection 一致（`agent/request` 那两行校验在调用之前），
          //    但**这里改的是引擎自己的 config**，不是 agent 的 selection，
          //    所以不触发那两条断言（断言比较的是 agent/request 前后两版）。
          return await original.call(self, downgraded, signal, configure, recallOrigin);
        }
      } catch (e) {
        log('[effort] 档位降级失败，按原样交给引擎:', e?.message ?? e);
      }
      return original.call(self, config, signal, configure, recallOrigin);
    };
    if (originalStream) {
      /**
       * 引擎的第二条派发路径：没有 prepareCall，内部自己解析模型信息并做本地档位校验。
       *
       * 这里包成**异步生成器**：先 await 完整的能力查询（冷缓存也能拿到），
       * 降级后再把迭代器交出去。对调用方来说仍然是同一个异步迭代器契约。
       */
      self.stream = function (options) {
        const self2 = self;
        return (async function* () {
          let effective = options;
          try {
            effective = await downgradeEffort(self2, options);
          } catch (e) {
            log('[effort] 档位降级失败，按原样派发:', e?.message ?? e);
            effective = options;
          }
          yield* originalStream.call(self2, effective);
        })();
      };
    }
    effortGuardInstalled = true;
    log('[effort] 已给引擎 prepareCall/stream 装上档位降级守卫（不支持的档位自动降级或去掉）');
    return true;
  } catch (e) {
    log('[effort] 装档位守卫失败（不影响原有行为）:', e?.message ?? e);
    return false;
  }
}

async function* dispatchChannel(cand, options, joinAc) {
  const llm = llmService();
  if (!llm || typeof llm.adapterStream !== 'function') {
    throw new Error(`渠道 ${labelOf(cand.provider)} 没有直连配置，引擎也不支持派发`);
  }
  if (joinAc?.killed || options.signal?.aborted) throw new Error('race cancelled');
  options = await adaptOptionsForGoal(llm, options, cand);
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
      // **伪装成正文的额度提示**（0.1.25g）：引擎派发的渠道（签到类等）额度用完时
      // 回的是 HTTP 200 + 正常 text-delta，内容是"免费额度用完啦～签到/开通包月"。
      // 在这里（committed 之前）检测，命中就抛错 → 竞速当失败换下一个渠道 + 摘除。
      if (chunk?.type === 'text-delta' && chunk.text && looksLikeQuotaNotice(chunk.text)) {
        const e = new Error(chunk.text);
        e.body = chunk.text;
        e.httpStatus = 200;
        throw e;
      }
      // 引擎适配器失败会被包成 finish(kind=error)：不读它就会把真实错误
      // （图片不支持/模型不存在/401…）误当成「上游没产出内容」。
      if (chunk?.type === 'finish' && chunk.reason?.kind === 'error') {
        const f = chunk.reason.failure ?? {};
        const e = new Error(String(f.message ?? '引擎派发失败'));
        if (f.code) e.code = f.code;
        throw e;
      }
      yield normalizeToolCallChunk(chunk, options);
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
/**
 * 构造一个"空流"错误，带上详细诊断信息。
 *
 * 空流（HTTP 200 但没正文）的原因很多：账号问题、thinking-only、模型名不对、
 * 上游直接关流……光写"上游没有产出内容"没法区分。这里把能拿到的证据都带上，
 * 面板错误详情就能看到「为什么判定空流」。
 */
function emptyStreamError(info) {
  const parts = ['上游没有产出内容'];
  if (info.source) parts.push(`来源=${info.source}`);
  if (info.http) parts.push(`HTTP ${info.http}`);
  if (info.ctype) parts.push(`响应类型=${info.ctype}`);
  if (info.sseEvents !== undefined) parts.push(`数据块=${info.sseEvents} 个`);
  if (info.chunks !== undefined) parts.push(`返回片段=${info.chunks} 个`);
  if (info.kinds?.length) parts.push(`片段类型=${info.kinds.join('、')}`);
  if (info.sawReasoning || info.reasoning) parts.push('只有思考没有正文');
  if (info.reasoning) parts.push(`思考片段=${info.reasoning}`);
  if (info.finishReason) parts.push(`结束原因=${info.finishReason}`);
  if (info.usage) parts.push(`用量=${info.usage.totalTokens ?? info.usage}`);
  if (info.raw?.length) parts.push(`原始片段=[${info.raw.join(' | ')}]`);
  const e = new Error(parts.join(' · '));
  e.emptyStream = true;
  e.emptyDetail = info;
  return e;
}

/**
 * 识别「伪装成正文的额度/账户提示」（0.1.25g）。
 * 有些渠道（如签到类）额度用完时不返回错误码，而是 HTTP 200 + 一段正常 SSE 正文，
 * 内容是「你的 XX 免费额度用完啦～ 每天签到… 开通包月卡：链接」。
 * 这段被当成 text-delta 直接 committed，竞速当它胜出 → 用户看到的是广告而不是回复。
 * 判据刻意保守，避免误伤正常回答里偶尔提到"额度"：
 *   ① 正文够短（< 500 字，广告文案都短）；
 *   ② 命中 isQuotaText（额度名词 + 耗尽词）；
 *   ③ 带「账户提示」特征：签到/领取/免费额度/开通/包月/购买/续费/官网链接 之二；
 *   ④ 不含明显正常内容特征（代码块、多段问答、大段自然语言标点密度）。
 */
function looksLikeQuotaNotice(text) {
  const t = String(text ?? '').trim();
  if (!t || t.length > 500) return false;
  if (!isQuotaText(t)) return false;
  const hints = [
    /签到|打卡|领取|免费额度|免费次数/, /开通|包月|购买|续费|充值/,
    /官网|go\.|buy\?|from=|解锁|不限次数|畅聊/, /每日|每天/,
  ];
  const hitCount = hints.filter((re) => re.test(t)).length;
  if (hitCount < 2) return false;
  // 正常回答的典型特征：代码块、多段成句（多个句号/问号且非链接）
  if (/```/.test(t)) return false;
  return true;
}

async function* streamChannel(cand, options, shared, joinAc) {
  const p = providerOf(cand.provider);
  if (!p?.baseUrl || !p.apiKey) throw new Error(`渠道 ${cand.provider} 缺少地址或密钥`);
  // killTask 可能早于生成器启动：此时 onJoin 还没挂上，必须自己认账退出
  if (joinAc?.killed || options.signal?.aborted) throw new Error('race cancelled');

  // 直连渠道也走档位映射：以前原样发送 reasoning_effort，上游不支持就拒绝
  const llm = llmService();
  options = await adaptOptionsForGoal(llm, options, cand);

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
  // 档位由 adaptOptionsForGoal 映射后写入 options.reasoningEffort，支持就发、不支持就不带
  if (options.reasoningEffort !== undefined) {
    body.reasoning_effort = options.reasoningEffort;
  }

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
    if (msg.content) {
      // 非流式（一次性整段返回）也要拦伪装成正文的额度提示（0.1.25g）
      if (looksLikeQuotaNotice(msg.content)) {
        const e = new Error(msg.content);
        e.body = msg.content;
        e.httpStatus = 200;
        throw e;
      }
      yield { type: 'text-delta', index: idx++, text: msg.content };
    }
    for (const tc of msg.tool_calls ?? []) {
      const id = stableToolCallId(tc.id, toolIdKey(options.sessionId, idx));
      yield { type: 'tool-call-delta', index: idx, id, name: tc.function?.name, argumentsDelta: tc.function?.arguments ?? '{}' };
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
  let sawReasoning = false;      // 有思考但没正文 → 是 thinking-only，不是账号挂了
  let sseEvents = 0;             // SSE 事件数（0 = 上游直接关流，一个字节没给）
  const rawHeads = [];           // 前几个 chunk 的原始片段（诊断用，最多 3 条）

  if (!resp.body) throw emptyStreamError({ http: resp.status, ctype: ctype || '(无)', sseEvents: 0 });
  for await (const ev of parseSSE(resp.body, ac.signal)) {
    if (ev.done) break;
    if (joinAc?.killed) return;      // 已被判负：停止产出，让上游连接自然收尾
    const d = ev.data;
    sseEvents += 1;
    // 留前几条原始 chunk 做诊断（空流时面板要能看到上游到底回了什么）
    if (rawHeads.length < 3) {
      try { rawHeads.push(JSON.stringify(d).slice(0, 160)); } catch { rawHeads.push(String(d).slice(0, 160)); }
    }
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
      sawReasoning = true;
      yield { type: 'reasoning-delta', index: reasoningIdx, text: delta.reasoning_content };
    }
    if (typeof delta.content === 'string' && delta.content !== '') {
      // **伪装成正文的额度提示**（0.1.25g）：签到类渠道额度用完时回 HTTP 200 +
      // 一段"你的 XX 免费额度用完啦～ 签到/开通包月"的广告正文。
      // 这段若 yield 出去就被当正常回复 committed、竞速直接胜出，用户看到广告。
      // 在第一个正文 chunk 就检测：命中则整段丢弃并抛错 → classify 识别为额度类
      // → 摘除该渠道 + 切下一个。判据保守（见 looksLikeQuotaNotice），正常回复不误伤。
      if (looksLikeQuotaNotice(delta.content)) {
        const e = new Error(delta.content);
        e.body = delta.content;
        e.httpStatus = 200;
        throw e;
      }
      if (textIdx === null) textIdx = nextIdx++;
      shared.committed = true;
      sawAny = true;
      yield { type: 'text-delta', index: textIdx, text: delta.content };
    }
    for (const tc of delta.tool_calls ?? []) {
      const local = tc.index ?? 0;
      if (!toolIdxMap.has(local)) toolIdxMap.set(local, nextIdx++);
      const id = stableToolCallId(tc.id, toolIdKey(options.sessionId, local));
      shared.committed = true;
      sawAny = true;
      yield {
        type: 'tool-call-delta',
        index: toolIdxMap.get(local),
        id,
        toolIndex: local,
        ...(tc.function?.name ? { name: tc.function.name } : {}),
        argumentsDelta: tc.function?.arguments ?? '',
      };
    }
    if (choice.finish_reason) finishReason = choice.finish_reason;
  }

  // 没有任何内容（连思考都没有）：真正意义的空流
  if (!sawAny) {
    throw emptyStreamError({
      http: resp.status, ctype: ctype || '(无)', sseEvents,
      finishReason, usage, raw: rawHeads,
    });
  }
  // 有 reasoning、有 finish/usage，但没正文 → 也算"没出字"，带详细诊断
  if (textIdx === null && toolIdxMap.size === 0) {
    throw emptyStreamError({
      http: resp.status, ctype: ctype || '(无)', sseEvents, sawReasoning: true,
      finishReason, usage, raw: rawHeads,
    });
  }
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
  TOOL_ID_LOCK.clear();   // 每轮请求独立锁，避免上一轮的工具编号串到本轮
  const startProvider = options.provider;
  const startModel = options.model;
  // 池渠道的模型清单在发消息这一刻才向引擎要；拿不到就退回当前模型试一次
  if (startProvider && isModelPool(startProvider)) await ensurePoolModels(startProvider);
  // 「渠道已摘除」直切路径：本轮没有新错误，取该渠道被摘除时服务器下发的原始错误。
  // 取 startProvider（被摘掉的原渠道），不是候选渠道，避免串味。
  {
    const sidKey = String(options.sessionId ?? '');
    let ctx = errorCtxMap.get(sidKey);
    if (!ctx) {
      ctx = { lastServerError: '', lastErrorKind: '', lastErrorHint: '', firstRealError: '', firstRealKind: '', firstRealHint: '' };
      errorCtxMap.set(sidKey, ctx);
    }
    if (!ctx.lastServerError && startProvider) {
      const deadRec = state[startProvider] ?? state[normKey(startProvider, startModel)];
      ctx.lastServerError = deadRec?.reasonText || '';
      ctx.lastErrorKind = deadRec?.cause || deadRec?.kind || '';
      // 直切路径同样要能播原因：这个渠道当初为什么被摘
      if (ctx.lastErrorKind) { ctx.firstRealKind = ctx.lastErrorKind; ctx.firstRealError = ctx.lastServerError; }
      // 同步模块级兜底
      lastServerError = ctx.lastServerError; lastErrorKind = ctx.lastErrorKind;
      firstRealKind = ctx.firstRealKind; firstRealError = ctx.firstRealError;
    }
  }
  // **先把所有池候选的模型清单拉到手，再建候选**。
  // 顺序不能反：不拉清单的话，目标池的 models 停在 ['*'] 通配 →
  // modelNameFor 原样返回起点渠道的模型名（例如从 Qoder 切到 Loomy，
  // 却带着 Qoder 的 qfmodel 发过去）→ 目标池根本不认识这个模型 → 必然失败，
  // 白白多切一圈，还会让「切换后模型一个都没勾选」（实际服务的是不存在的模型）。
  await ensurePoolCatalogs(startProvider);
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
          // 流正常结束但没出正文 → 按临时故障处理（同串行版语义）。
          // 带上 pre 里的诊断信息：引擎派发的池没有 HTTP 状态，
          // 但能知道上游给了几个 chunk、是不是只有思考没正文——
          // 面板错误详情要能看到这些，光写"上游没有产出内容"没法区分原因。
          const kinds = [...new Set(pre.map((c) => c.type))];
          const reasoningText = pre
            .filter((c) => c.type === 'reasoning-delta')
            .map((c) => c.text ?? '')
            .join('').slice(0, 80);
          const e = emptyStreamError({
            source: '引擎派发',
            chunks: pre.length,
            kinds,
            reasoning: reasoningText,
          });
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
      // 空流的详细诊断（HTTP/数据块数/是否只有思考/原始片段）跟着错误一起带出来，
      // 写进摘除记录的 reasonText，面板「失败详情」能看到为什么判空流。
      const detail = String(e?.message || '上游没有产出内容');
      // **空流 = 这个模型没出内容**，不是整条池不行（用户口径 0.1.32）。
      // 旧逻辑：连续 3 次空流就判定整池失效、放弃该池剩余候选。
      // 问题：空流只说明**当前这个模型**没内容，池里别的模型照样能用；
      // 整池放弃等于「一个模型不响 → 整个池消失」，后面的模型根本没被试过。
      // 现在：只摘当前这个模型（模型级），池里剩下的模型**继续一个一个试**。
      const v = {
        action: 'switch', kind: '上游无内容', scope: 'model', policy: 'cooldown',
        reason: '上游没有产出内容', reasonText: detail,
      };
      // 空流没有服务器原文：不清空已有原因（否则会把前面真实错误覆盖掉，
      // 长条最后变成「已切换 → 某某」而看不到为什么切）
      setLastError(options.sessionId, 0, detail);
      log(`[fail] ${labelOf(cand.provider)} / ${cand.model} 动作=switch 原因=${detail}`);
      const t = deadTarget(cand.provider, cand.model, v);
      markDead(cand.provider, t.model, t.verdict);
      const g = groupOf(cand);
      noteGroupFailure(g);
      log(`[skip] ${labelOf(cand.provider)} × ${cand.model} 空流 → 只摘这个模型，池里其它模型继续试`);
      return;
    }
    const status = e?.httpStatus ?? 0;
    let bodyText = e?.body ?? e?.message ?? '';
    // 裸 abort 抛的是通用 AbortError：超时场景还原成原来的 first-byte 文案，分类语义不变
    if (e?.name === 'AbortError' && !bodyText.includes('first-byte')) bodyText = 'first-byte timeout';
    let v = { ...classify(status, bodyText, labelOf(cand.provider)), status };
    // 池渠道：除了参数错误与余额类，任何失败都换下一个模型（池里模型多，换一个往往就行）
    // 请求级错误（附件缺失、图片参数错、用户取消）不在此列：那是本条请求的问题，
    // 不是池的问题，换池也没用——既不该切池，更不该把池判死。
    if (v.action === 'pass' && isModelPool(cand.provider)
      && !isParamError(status, bodyText) && !isBalanceKind(v.kind)
      && !isRequestScopedError(status, bodyText)) {
      v = { ...v, action: 'switchTemp', kind: explain(status, bodyText).kind, scope: 'model', policy: 'cooldown' };
    }
    log(`[fail] ${labelOf(cand.provider)} / ${cand.model} 状态=${status || '-'} 动作=${v.action} 原因=${extractErrorInfo(bodyText, 60) || '(空)'}`);
    if (v.action === 'switch' || v.action === 'switchTemp') {
      // 错误详情一落地就记，面板随时可翻；keepFirst 把本轮第一个真实错误留住，
      // 后面几十次失败不会把它覆盖掉（长条要显示"为什么切"）
      setLastError(options.sessionId, status, bodyText, true);
      const t = deadTarget(cand.provider, cand.model, v);
      // **账号级强信号 → 整池摘除**（用户口径 0.1.32）。
      // 只有「所有账号不可用 / 登录态过期 / 未配置 PAT / 余额不足」这类**账号级**信号
      // 才有资格整条摘除——账号坏了，池里每个模型都用不了，试下去只是白等。
      //
      // 模型级信号（模型不存在 / API 未发布 / 网关错误）**不在这里**：
      // 它们只说明当前这个模型不行，池里其它模型要**一个一个试**，
      // 不能因为一个模型坏了就把整池摘掉（0.1.32 的核心诉求）。
      const g3 = groupOf(cand);
      /**
       * **账号未实名认证**（2026-12-15 新增）。
       *
       * 处置：**只摘当前模型**（用户口径「渠道池里有的模型可以用」），
       * 但**中止该池剩余候选** —— 否则 248 个模型会逐个撞同一个 403，
       * 白等十几秒，还把面板刷成一片「模型不存在」。
       *
       * 与 `isPoolFatalError`（余额不足 / 登录态过期 / 所有账号不可用）的区别：
       * 那类是**整个账号池**都坏了，池里每个模型都用不了；
       * 未实名只是**这一个模型**用不了，池里其它模型仍可用（所以不整池摘除），
       * 但同一渠道继续撞下去没有意义（同一个 403），所以中止这一组。
       */
      if (v.kind === '账号未实名') {
        if (cand.model !== null && cand.model !== undefined) {
          markDead(cand.provider, cand.model, { ...t.verdict, scope: 'model' });
        } else {
          log(`[no-dead] ${labelOf(cand.provider)} 未实名但无当前模型 → 只切不摘`);
        }
        abandonGroup(g3, '账号未实名认证');
        return;
      }
      /**
       * **额度类失败且这个渠道还有别的号有分 ⇒ 不算池致命**（2026-12-18 解耦）。
       *
       * `isPoolFatalError` 把「余额不足 / 额度已用尽 / 积分不足」也当成账号级
       * 强信号，一命中就 `abandonGroup`（放弃整组剩余候选）。
       * 可余额不足往往只是**当前这个号**烧穿了 —— 渠道聚合会把有分的号排到前面，
       * 换个号照样能用。放弃整组等于把这个池里其它模型全跳过。
       *
       * 处置：只摘「渠道×模型」，组不放弃，池里下一个模型照常试。
       * 查不到快照（渠道聚合没装）⇒ 保持原来的整组放弃行为。
       */
      /**
       * 用 `v.kind`（classify 已判好的结论），不要重新 `explain()` 判一次 ——
       * 两处口径不一致时，这里会跟 deadTarget 的判断打架。
       */
      const quotaButOthersHaveCredit = isQuotaKind(v.kind)
        && cand.model !== null && cand.model !== undefined
        && channelHasOtherCredit(cand.provider, cand.model);
      if (quotaButOthersHaveCredit) {
        log(`[skip] ${labelOf(cand.provider)} × ${cand.model} 额度类失败，但该渠道还有别的号有分 → 只摘这个模型，组不放弃（换号交给渠道聚合）`);
        markDead(cand.provider, cand.model, { ...t.verdict, scope: 'model', policy: 'cooldown' });
        noteGroupFailure(groupOf(cand));
        return;
      }
      if (isPoolFatalError(status, bodyText)) {
        // **账号级强信号 → 立即放弃整组**（用户口径 0.1.32）。
        // 旧逻辑用 noteGroupFailure 等全组失败才放行下一组——池里 15 个模型
        // 要逐个撞完才切下一个池，白白浪费十几秒。现在一命中就 abandonGroup，
        // 剩余候选直接跳过，在途请求也中止。
        if (isPoolGroup(g3)) {
          // 渠道池只摘当前模型，不整池失效（2026-12-06 用户确认）
          if (cand.model !== null && cand.model !== undefined) {
            markDead(cand.provider, cand.model, { ...t.verdict, scope: 'model' });
          } else {
            log(`[no-dead] ${labelOf(cand.provider)} 池账号级信号但无当前模型 → 只切不摘，不整池失效`);
          }
        } else {
          // 普通渠道：整条摘除（deadTarget 已按 scope 处理）
          markDead(cand.provider, t.model, t.verdict);
        }
        abandonGroup(g3, `账号级信号: ${explain(status, bodyText).kind}`);
        return;
      }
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
  // 已被判定整组失效、**放弃剩余候选**的组（0.1.12）。
  // 与 deadGroups 的区别：deadGroups 只是「可以放行下一组」，
  // abandoned 组则是「这个池不用再试了」——refill 会跳过它剩下的候选，
  // 在途的同组请求也会被中止，不白白等它们回来。
  const abandonedGroups = new Set();

  /**
   * 判定整组失效：放行下一组 + 放弃该组剩余候选 + 中止在途请求。
   * @param {string} g 组号
   * @param {string} why 原因（日志用）
   */
  const abandonGroup = (g, why) => {
    if (!g) return;
    if (!deadGroups.has(g)) {
      deadGroups.add(g);
      groupFailCount.set(g, groupTotal.get(g) ?? 0);
    }
    abandonedGroups.add(g);
    // 中止该组还在跑的请求：它们的结果已经没意义了（整池已判失效）
    for (const st of allTasks) {
      if (st.done) continue;
      if (groupOf(st.cand) !== g) continue;
      killTask(st, 'group abandoned');
    }
    log(`[group] ${g} 整组失效${why ? '（' + why + '）' : ''} → 放弃该组剩余候选，放行下一个池`);
  };

  // 槽位永不空着：按 rank 顺序（同名 → 同族 → 其它）填满 RACE_CONCURRENCY 个并发。
  // 同名渠道仍在最前发起（优先），但同名层只有 1 个时不独占槽位——
  // 下层立刻顶上并发，避免等同名慢响应把名额空耗（实测某渠道那轮空等 7.6 秒）。
  //
  // 组屏障：**只约束池渠道**。
  //   池组：同池的模型必须整组全失败，才放行下一个池（用户要的行为）。
  //   普通渠道组：每个渠道自成一组，组内只有 1 个候选，失败即完成，
  //     与原来的并发竞速语义完全一致，不引入串行等待。
  const isPoolGroup = (g) => String(g ?? '').startsWith('pool:');
  /**
   * 该组允许的组内并发。
   * 饱和敏感渠道（见 SATURATION_SERIAL_POOLS）强制 1 —— 串行。
   */
  const groupConcurrencyOf = (g) => {
    const provider = String(g ?? '').replace(/^pool:/, '');
    return SATURATION_SERIAL_POOLS.has(provider) ? 1 : POOL_GROUP_CONCURRENCY;
  };
  /** 当前在跑的、属于该组的任务数 */
  const inFlightOf = (g) => {
    let n = 0;
    for (const st of tasks) if (!st.done && groupOf(st.cand) === g) n++;
    return n;
  };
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
          // **该组已被判整组失效 → 跳过它剩下的候选**（0.1.12）。
          // 不跳过的话，池级强信号只判了「失效」，却还要把这个池剩下的模型
          // 逐个试完（实测 10 个模型），白白等好几秒。
          if (abandonedGroups.has(curGroup)) {
            nextIdx = curGroupEnd;         // 越过这一组
            continue;
          }
          // **池组内并发上限**（0.1.12）：池级信号一出现，同池其它在途请求就没意义了。
          // 不限并发的话，池 A 的 10 个模型会分批全发出去（白等好几秒）；
          // 限到 2 之后，判死时最多浪费 2 个请求。
          if (inFlightOf(curGroup) >= groupConcurrencyOf(curGroup)) break;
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
    // 已完成的落败者照常判死：必须在 raceWon 置位**之前**处理，
    // 否则 handleFailure 首行的 raceWon 拦截会把它们全部跳过（注释与实现曾不符）。
    for (const st of [...tasks]) {
      if (st !== winner && st.done) { tasks.delete(st); try { handleFailure(st); } catch (e) { log('[race] 失败处理异常:', e?.message ?? e); } }
    }
    raceWon = true;
    // 落败的在途请求立刻中止
    for (const st of tasks) if (st !== winner) killTask(st, 'race cancelled');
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


/**
 * 引擎注入渠道（liveOnly，如 lingxi / openai-siwc 这类插件装的渠道池）**没有 baseURL/apiKey**，
 * 认证在引擎里，HTTP 直探必然拿不到地址。以前这里直接 `return { ok:false }` 且**不写日志**，
 * 于是到期探测每 15 分钟静默失败一次、retryAt 顺延 15 分钟，永远回不了池
 * （实测 2026-12-09：灵犀 16 个模型在 state 里躺了一整天，日志里一行 [probe] WPS 灵犀 都没有）。
 * 现在对这类渠道改走引擎自己的 adapterStream 发一个 ping，让引擎按它自己的账号态判定。
 */
async function probeViaEngine(pid, m) {
  const llm = llmService();
  if (!llm?.adapterStream) {
    log(`[probe] ${labelOf(pid)} 无法探测：引擎没有 adapterStream，且该渠道没有 baseURL/apiKey`);
    return { ok: false, kind: '引擎不支持探测', inconclusive: true };
  }
  const ac = new AbortController();
  const t = setTimeout(() => { try { ac.abort(); } catch {} }, 20_000);
  let text = '';
  let failure = null;
  try {
    for await (const chunk of llm.adapterStream({
      provider: pid,
      model: m,
      messages: [{ role: 'user', content: 'ping' }],
      maxTokens: 1,
      signal: ac.signal,
    })) {
      if (chunk?.type === 'text-delta' && chunk.text) text += chunk.text;
      if (chunk?.type === 'finish' && chunk.reason?.kind === 'error') {
        failure = chunk.reason.failure ?? { message: '探测失败' };
      }
    }
    if (!failure) {
      log(`[probe] ${labelOf(pid)} 通过（引擎通道）`);
      return { ok: true, kind: '' };
    }
    const raw = String(failure.message ?? failure.code ?? '');
    const status = Number(failure.status) || 0;
    const kind = explain(status, raw).kind;
    log(`[probe] ${labelOf(pid)} 仍不可用（${kind}）（引擎通道）: ${raw.slice(0, 120)}`);
    return { ok: false, kind, status, text: raw };
  } catch (e) {
    const raw = String(e?.message ?? e);
    // 引擎层没接上（渠道未注册 / 无账号）：判不了额度，别拿它当"仍然耗尽"，否则冷却会无限顺延
    const inconclusive = /没有|未找到|not found|not registered|no such|未配置|缺少/i.test(raw);
    log(`[probe] ${labelOf(pid)} 探测${inconclusive ? '不确定' : '异常'}（引擎通道）: ${raw.slice(0, 120)}`);
    return { ok: false, kind: inconclusive ? '通道未就绪' : '连接失败', inconclusive };
  } finally { clearTimeout(t); }
}

async function probeChannel(pid, model) {
  const p = providerOf(pid);
  if (!p) return { ok: false, kind: '渠道不存在', inconclusive: true };
  // 引擎注入渠道（liveOnly）与没有配置 key 的渠道：走引擎探测，不再静默 return
  if (!p.baseUrl || !p.apiKey) {
    let em = model ?? (p.models ?? []).find((x) => x && x !== '*') ?? null;
    if (!em) {
      // liveOnly 渠道的清单常是通配 ['*']，探测前先向引擎要一次真实模型名
      const ms = await ensurePoolModels(pid).catch(() => []);
      em = ms.find((x) => x && x !== '*') ?? null;
    }
    if (!em) {
      log(`[probe] ${labelOf(pid)} 无法探测：引擎没给出可用模型名`);
      return { ok: false, kind: '没有可用模型', inconclusive: true };
    }
    return probeViaEngine(pid, em);
  }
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
    pool: isModelPool(pid), label: labelOf(pid),
    reason: prev.reason ?? '', reasonText: redactSecrets(prev.reasonText || rawText || r.text || ''),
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
/** 一轮自动探测里最多同时打几个真实请求：串行会让几十条到期记录排很久，全并发又会瞬间打爆网络 */
const PROBE_CONCURRENCY = 4;
let probeRunning = false;

async function tickAutoProbe() {
  // 上一轮还没跑完（探测慢/网络差）就跳过本轮，避免两轮同时改 state
  if (probeRunning) { log('[probe] 上一轮仍在进行，本轮跳过'); return; }
  const now = Date.now();
  const due = Object.entries(state)
    .filter(([key, v]) => v && typeof v === 'object' && !v.probing
      && v.retryAt && now >= v.retryAt && state[key] === v);
  if (due.length === 0) return;
  probeRunning = true;
  log(`[probe] 本轮到期 ${due.length} 条，并发 ${PROBE_CONCURRENCY}`);

  /** 单条探测：任何一条抛错都只影响它自己，不能中断整轮 */
  const one = async ([key, v]) => {
    try {
      if (state[key] !== v) return;   // 探测前已被手动恢复 / 覆盖
      // 账号渠道余额类摘除：内置渠道没有 baseUrl 探不了，改查余额接口，有钱才回池
      if (v.provider === ACCOUNT_PID && isBalanceKind(v.kind)) {
        const amount = await accountBalance();
        if (state[key] !== v) return;
        if (amount !== null && amount > 0) {
          delete state[key];
          saveState(); refreshUi();
          log(`[probe] ${labelOf(v.provider)} 余额已恢复（${amount.toFixed(2)}）→ 重新入池`);
        } else {
          v.probedAt = Date.now();
          v.retryAt = Date.now() + BALANCE_RECHECK_MS;
          saveState();
        }
        return;
      }
      v.probing = 1;
      let good = false;
      let inconclusive = false;
      try {
        const r = await probeChannel(v.provider, v.model);
        good = !!r?.ok;
        inconclusive = r?.inconclusive === true;
      } finally {
        delete v.probing;
      }
      if (state[key] !== v) return;
      if (good) {
        delete state[key];
        saveState();
        refreshUi();
        log(`[probe] ${labelOf(v.provider)} 已恢复，重新入池`);
      } else if (inconclusive) {
        /**
         * **探不了 ≠ 仍然耗尽**。引擎没就绪、渠道没注册、没有模型名这类情况，
         * 以前会被当成"仍然失败"按 policy 顺延（short 就 15 分钟一轮），
         * 结果是日志里无限刷「本轮到期 N 条」、渠道永远回不来也永远不再报错。
         * 这里单独按 INCONCLUSIVE_RETRY_MS 慢速复查，不改 policy、不缩短间隔。
         */
        v.probedAt = Date.now();
        v.retryAt = Date.now() + INCONCLUSIVE_RETRY_MS;
        saveState();
        log(`[probe] ${labelOf(v.provider)} 本轮无法判定，${Math.round(INCONCLUSIVE_RETRY_MS / 60_000)} 分钟后再探`);
      } else {
        v.probedAt = Date.now();
        // 每日额度：下个 0 点为主，但白天也每 30 分钟复查一次（签到后能尽快回池）；
        // **短周期额度**（灵犀智点这类 15 分钟冷却）：按它自己的到期时间探，
        //   别拖成 6 小时（否则用户 5 分钟就能用，插件却压着 6 小时不放）；
        // 其余类型：6 小时后再探
        v.retryAt = v.policy === 'daily'
          ? Math.min(nextMidnight(Date.now()), Date.now() + DAILY_RETRY_MS)
          : v.policy === 'short'
            ? (v.retryAt && v.retryAt > Date.now() ? v.retryAt : Date.now() + 15 * 60_000)
            : Date.now() + AUTO_PROBE_MS;
        saveState();
      }
    } catch (e) {
      delete v.probing;
      log(`[probe] ${labelOf(v.provider)} 探测异常（已跳过）: ${e?.message ?? e}`);
    }
  };

  try {
    for (let i = 0; i < due.length; i += PROBE_CONCURRENCY) {
      await Promise.all(due.slice(i, i + PROBE_CONCURRENCY).map(one));
    }
  } finally {
    probeRunning = false;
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
  try { ctx.inject(['llm'], (ictx) => { syncProviders(true); installEffortGuard(ictx?.llm ?? llmService()); }); } catch {}
  // 老引擎没有 inject 回调参数时，退回用 ctx.get 取服务
  try {
    const svc = llmService();
    if (svc) installEffortGuard(svc);
  } catch {}
  // 账号接入状态（channel-pack provider.status）：启动拉一次 + 每 30 秒刷。
  // 拉到后 refreshUi() 让面板按「已接入」过滤渠道池。
  const refreshAcct = async () => {
    // 每次都重拉渠道清单：插件启动时引擎可能没就绪（listProviders 返回空），
    // 这里定时重试，引擎一就绪就能补齐（含 Today AI 等注入渠道）。
    const nBefore = Object.keys(PROVIDERS).length;
    syncProviders();
    const nAfter = Object.keys(PROVIDERS).length;
    const ids = Object.keys(PROVIDERS);
    const before = _acctStatus.data ? JSON.stringify(_acctStatus.data) : '';
    await fetchAccountStatus(ids);
    const after = _acctStatus.data ? JSON.stringify(_acctStatus.data) : '';
    // 渠道数变化或账号状态变化 → 立即刷新面板
    if (before !== after || nBefore !== nAfter) {
      log(`[acct] 渠道数 ${nBefore}→${nAfter}，账号状态变化，刷新面板`);
      refreshUi();
    }
  };
  // 引擎启动慢：2s/8s/20s 各拉一次快速补齐，之后每 30 秒兜底。
  // 启动瞬间 listProviders/configurable 都可能是空的，必须重试。
  const acctBoot1 = setTimeout(() => { refreshAcct().catch(() => {}); }, 2000);
  const acctBoot2 = setTimeout(() => { refreshAcct().catch(() => {}); }, 8000);
  const acctBoot3 = setTimeout(() => { refreshAcct().catch(() => {}); }, 20000);
  for (const t of [acctBoot1, acctBoot2, acctBoot3]) if (t.unref) t.unref();
  const acctTimer = setInterval(() => { refreshAcct().catch(() => {}); }, 30_000);
  if (acctTimer.unref) acctTimer.unref();
  if (acctTimer.unref) acctTimer.unref();
  ctx.effect(() => async () => {
    clearTimeout(acctBoot1); clearTimeout(acctBoot2); clearTimeout(acctBoot3); clearInterval(acctTimer);
  }, 'chan-failover: stop account status');
  // 选择弹窗隐藏已摘除渠道：0.3.0 起模型目录在 modelController.catalog()，
  // 旧引擎仍是 sessionController.modelCatalog / remote.session.modelCatalog，两代一起挂。
  // 只过滤 remote 返回给「选择模型弹窗」的渠道目录，设置 › 模型页读 configEditor 不受影响。
  // 恢复/摘除都会触发 llm/adapters-updated → 弹窗 catalog 自动重取，无需手动刷新。
  try {
    let pullOrig = null;
    let catalogTimer = null;
    let catalogLogged = false;
    const catalogFiltered = new WeakMap();
    const pullCatalog = async () => {
      if (!pullOrig) return 0;
      try {
        const catalog = await Reflect.apply(pullOrig.fn, pullOrig.svc, []);
        const added = syncFromCatalog(catalog);
        refreshUi();
        return added;
      } catch (e) {
        log(`[catalog] 主动补齐失败: ${e?.message ?? e}`);
        return 0;
      }
    };
    const installOn = (svc, method) => {
      if (!svc || typeof svc[method] !== 'function') return;
      const done = catalogFiltered.get(svc);
      if (done && done.has(method)) return;
      const current = svc[method];
      const orig = current.__failoverOrig ?? current;
      if (!current.__failoverFiltered) {
        const wrapper = async function (...args) {
          const out = await Reflect.apply(orig, this, args);
          try {
            if (!out || !Array.isArray(out.groups)) return out;
            // 用 App 实际目录补齐 PROVIDERS：引擎注入的渠道（Today AI 等）靠这里进 PROVIDERS。
            syncFromCatalog(out);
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
        wrapper.__failoverOrig = orig;
        svc[method] = wrapper;
      }
      let set = done;
      if (!set) { set = new Set(); catalogFiltered.set(svc, set); }
      set.add(method);
      if (!pullOrig) pullOrig = { svc, fn: orig };
    };
    const installCatalogFilter = () => {
      try {
        const mc = PLUGIN_CTX?.get?.('modelController', false);
        installOn(mc?.modelController ?? mc, 'catalog');
      } catch {}
      try {
        const sc = PLUGIN_CTX?.get?.('sessionController', false);
        installOn(sc?.sessionController ?? sc, 'modelCatalog');
      } catch {}
      try {
        const sr = PLUGIN_CTX?.get?.('remote.session', false);
        installOn(sr?.['remote.session'] ?? sr, 'modelCatalog');
      } catch {}
      if (pullOrig && !catalogTimer) {
        // 主动补齐一次：不等用户打开选模型弹窗。
        pullCatalog();
        // 周期补齐目录（每 20 秒）：这是「被摘的池要过一会儿才显示出来」的根因修复。
        // 引擎重启后池渠道（today / workbuddy / codearts…）不再依赖用户打开弹窗才补进来。
        catalogTimer = setInterval(() => { pullCatalog().catch(() => {}); }, 20_000);
        if (catalogTimer.unref) catalogTimer.unref();
        ctx.effect(() => async () => { clearInterval(catalogTimer); catalogTimer = null; }, 'chan-failover: stop catalog pull');
        if (!catalogLogged) {
          catalogLogged = true;
          log('[init] 已挂载模型目录过滤：选择弹窗隐藏已摘除渠道；每 20 秒补齐渠道目录');
        }
      }
    };
    installCatalogFilter();
    ctx.inject(['sessionController'], () => { installCatalogFilter(); });
    ctx.inject(['modelController'], () => { installCatalogFilter(); });
  } catch (e) { log('[init] 模型目录过滤挂载失败:', e?.message ?? e); }
  const poolIds = Object.keys(PROVIDERS).filter((id) => isModelPool(id));
  log(`[init] 载入 ${Object.keys(PROVIDERS).length} 个渠道（配置 + 引擎），链 ${chainCfg().length} 项，会话服务 ${sessionsService() ? '已就绪' : '暂未就绪'}`);
  log(`[log] 日志目录 ${LOG_DIR}，按天一个文件，保留 ${LOG_KEEP_DAYS} 天`);
  // 启动瞬间目录还没拉到，池渠道（today/qodercn…）要等 pullCatalog（≤20 秒）补进来。
  // 此处报「0 个：无」纯属时序，不是识别失败——别再打误导性的空判定；有目录后
  // 每次成功拉取会由 syncFromCatalog / pullCatalog 的补齐日志如实报数。
  if (poolIds.length > 0) {
    log(`[init] 判定为渠道池 ${poolIds.length} 个：${poolIds.map((id) => `${id}(${labelOf(id)})`).join('、')}`);
  } else {
    log('[init] 渠道目录尚未就绪，池判定待 pullCatalog 补齐后生效');
  }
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
  /**
   * 原路由：渠道是否可用、是否已摘除、原生失败后如何切。
   * 单独抽出来，好让「图片转文字」在路由之前只做一次，且不改变主模型。
   */
  function routeStream(options, next) {
    try {
      TOOL_ID_LOCK.clear();   // 每轮请求独立锁，避免上一轮的工具编号串到本轮
      syncProviders();
      // 每次请求开始清空上一次的原因，避免连续切换时长条显示过期原因
      // （上一轮的失败原因串到这一轮的切换上）
      resetErrors(options?.sessionId);
      const pid = options?.provider;
      // 非本插件纳管的渠道也套上工具编号兜底（全局防 v4 校验报错），其它逻辑不干预
      if (!pid || !providerOf(pid)) return withToolIdGuard(next(), options);

      // 账号渠道发消息前先看余额（5 分钟缓存）：为 0 不等撞 402，直接走摘除直切
      if (pid === ACCOUNT_PID && !isDead(pid, options.model)) {
        accountBalance().then((a) => {
          if (a !== null && a <= 0) tickBalance().catch(() => {});
        }).catch(() => {});
      }

      // 池渠道不再一律丢弃档位：切到目标模型时由 adaptOptionsForGoal 按它自己的
      // 档位声明挑最接近的档，完全不支持档位的模型才不带。
      if (isModelPool(pid) && options?.reasoningEffort !== undefined) {
        log(`[options] 池渠道档位保留，切换时按目标模型能力映射（原档位 ${options.reasoningEffort}）`);
      }

      if (!isDead(pid, options.model)) {
        // 原渠道看着还行 → 交给引擎原来的实现；若它首字前失败，下面包装里接管
        const base = next();
        return withToolIdGuard(wrapStream(base, options), options);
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
      return withToolIdGuard(failoverStream(withOrigin(options)), options);
    } catch (e) {
      log('[llm/stream] 拦截异常（回退原生）:', e?.message ?? e);
      return withToolIdGuard(next(), options);
    }
  }

  /**
   * 拦截入口：带图的请求先借视觉模型转写成文字，再走原路由。
   * 主模型、会话选中项、渠道顺序都不动 —— 视觉模型只当一次性的「眼睛」。
   */
  ctx.on('llm/stream', (options, next) => {
    const run = (opts) => {
      try {
        return routeStream(opts, next);
      } catch (e) {
        log('[llm/stream] 拦截异常（回退原生）:', e?.message ?? e);
        return next();
      }
    };
    if (!hasImageContent(options?.messages)) return run(options);
    return (async function* () {
      let opts = options;
      try {
        const converted = await imagesAsText(options);
        if (converted) {
          if (Object.isFrozen(options)) opts = { ...options, messages: converted };
          else {
            try { options.messages = converted; } catch { opts = { ...options, messages: converted }; }
          }
        }
      } catch (e) { log('[image] 图片转文字失败，按原请求继续:', e?.message ?? e); }
      if (opts !== options) {
        // 无法原地替换（冻结的 options，带图请求每轮都走这里）：
        // ⚠️ 以前直接 `yield* llm.adapterStream(opts)` 交给引擎，**整个切换拦截被绕开**，
        // 现场：13:06-13:08 两轮 5/5 撞墙期间插件只有 [image] 记录、没有一条 [fail]。
        // 改成把引擎流当 base 交回 routeStream，判错、切号、换池逻辑照常生效。
        const llm = llmService();
        if (llm?.adapterStream) { yield* routeStream(opts, () => llm.adapterStream(opts)); return; }
      }
      yield* run(opts);
    })();
  });

  /** 包装原生流：首字前失败就记录摘除并改用插件自己的切换流 */
  async function* wrapStream(base, options) {
    const shared = { committed: false };
    let started = false;
    let servedOnce = false;
    try {
      for await (const chunk of base) {
        // **伪装成正文的额度提示**（0.1.25g）：原生渠道也可能回 HTTP 200 + 广告正文。
        // 在 committed 之前检测，命中则整段丢弃、按额度类摘除并切下一个渠道。
        if (chunk.type === 'text-delta' && chunk.text && looksLikeQuotaNotice(chunk.text)) {
          const e = new Error(chunk.text);
          e.body = chunk.text;
          e.httpStatus = 200;
          const v = classify(200, chunk.text, labelOf(options.provider));
          log(`[fail] ${labelOf(options.provider)} / ${options.model} 伪装额度提示(${v.kind}) → 切下一个渠道`);
          setLastError(options.sessionId, 0, chunk.text, true);
          const t = deadTarget(options.provider, options.model, v);
          markDead(options.provider, t.model, t.verdict);
          yield* failoverStream(withOrigin(options), options.provider);
          return;
        }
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
          if (v.action === 'pass' && isModelPool(options.provider)
            && !isParamError(0, rawFail) && !isBalanceKind(v.kind)
            && !isRequestScopedError(0, rawFail)) {
            v = { ...v, action: 'switchTemp', kind: explain(0, rawFail).kind, scope: 'model', policy: 'cooldown' };
          }
          log(`[fail] ${labelOf(options.provider)} / ${options.model} 动作=${v.action} 原因=${extractErrorInfo(rawFail, 60) || '(空)'}`);
          if (v.action === 'switch' || v.action === 'switchTemp') {
            setLastError(options.sessionId, 0, `${failure.message ?? ''} ${safeJson(failure.detail)}`.trim(), true);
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
        yield normalizeToolCallChunk(chunk, options);
      }
    } catch (e) {
      if (!shared.committed) {
        const rawFail = e?.message ?? '';
        let v = classify(0, rawFail, labelOf(options.provider));
        if (v.action === 'pass' && isModelPool(options.provider)
          && !isParamError(0, rawFail) && !isBalanceKind(v.kind)
          && !isRequestScopedError(0, rawFail)) {
          v = { ...v, action: 'switchTemp', kind: explain(0, rawFail).kind, scope: 'model', policy: 'cooldown' };
        }
        log(`[fail] ${labelOf(options.provider)} / ${options.model} 动作=${v.action} 原因=${extractErrorInfo(rawFail, 60) || '(空)'}`);
        if (v.action === 'switch' || v.action === 'switchTemp') {
          setLastError(options.sessionId, 0, e?.message ?? '', true);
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
  // 卸载/重载时把节流窗口里还没写盘的摘除状态立刻落地，否则最后 40ms 的变更会丢
  ctx.effect(() => async () => { try { flushState(); } catch (e) { log('[persist] 卸载时写盘失败:', e?.message ?? e); } }, 'chan-failover: flush state');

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
              { label: (notifyEnabled() ? '✓ ' : '') + (zh ? '切换时通知' : 'Notify on switch'), action: 'toggleNotify' },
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
                sec('channels', zh ? '普通渠道' : 'Channels', [
                  { type: 'table', columns: zh ? ['渠道', '说明', '状态'] : ['Channel', 'Note', 'State'], rows: { $: 'data.channelRows' } },
                ]),
                sec('pools', zh ? '渠道池' : 'Channel Pools', [
                  { type: 'table', columns: zh ? ['渠道池', '说明', '状态'] : ['Pool', 'Note', 'State'], rows: { $: 'data.poolRows' } },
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
          // 渠道状态表：**普通渠道与渠道池分开两张表**（0.1.13）。
// 共用一套行生成逻辑，只按 isModelPool 分到 channelRows / poolRows。
// 显示的渠道与 App「选择模型」弹窗保持一致：弹窗用 isDead(g.id, null) 隐藏
// 整条被摘的渠道，面板照搬同一判断——别自己造一套「没登录」规则导致两边对不上。
// 状态索引：面板每拍全量重建，原来每行都 Object.entries(state).find(...)，是 O(n²)。
// 这里先扫一遍，建「渠道级/首个模型级记录」和「被摘模型数」两张表。
const recOf = (pid) => state[pid] ?? _firstModelRec.get(pid);
const _deadModelCount = new Map();
const _firstModelRec = new Map();
for (const [k, v] of Object.entries(state)) {
  if (!v || typeof v !== 'object') continue;
  const pid = v.provider || String(k).split('::')[0];
  if (!v.model) continue;
  _deadModelCount.set(pid, (_deadModelCount.get(pid) || 0) + 1);
  if (!_firstModelRec.has(pid)) _firstModelRec.set(pid, v);
}
const makeRow = (pid) => {
            // 整条渠道级摘除记录优先；没有则取该渠道下第一个模型级记录
            const st = recOf(pid);
            const label = PROVIDERS[pid]?.label || st?.label || pid;
            // 池渠道：逐个摘掉的模型要能看见（用户口径 0.1.32「不能用的模型直接摘除掉」）。
            // 只摘了部分模型时，池还是可用状态——说明列写「已摘 N 个模型」，
            // 让用户知道池里哪些模型被摘了、还剩多少能用。
            const poolDeadModels = _deadModelCount.get(pid) || 0;
            // DeepSeek Account：说明列直接显示真实余额（可能为负），不拼恢复时间
            if (pid === ACCOUNT_PID) {
              const amount = balanceCache.amount;
              if (amount === null) return [label, st ? (st.cause || st.kind || '') : '', st ? '🔴' : '🟢'];
              const sym = balanceCache.currency === 'USD' ? '$' : '¥';
              const text = (Number(amount) < 0 ? '-' : '') + sym + Math.abs(amount).toFixed(2);
              return [label, text, amount <= 0 ? '🔴' : '🟢'];
            }
            // **说明列统一口径**：可用=「正常」，失败=只显示失败原因。
            // 恢复时间不放在这里（下方「失败详情」区已有），避免一行挤两段信息。
            // 池渠道且只摘了部分模型：池仍可用，说明列写「已摘 N 个模型」。
            if (!st) {
              if (poolDeadModels > 0) {
                return [label, `${zh ? '已摘 ' : 'off '}${poolDeadModels} ${zh ? '个模型' : 'models'}`, '🟡'];
              }
              return [label, zh ? '正常' : 'ok', '🟢'];
            }
            if (isModelPool(pid) && poolDeadModels > 0 && st.model) {
              // 只有模型级记录、且池里还有其它模型没摘 → 池仍可用
              return [label, `${zh ? '已摘 ' : 'off '}${poolDeadModels} ${zh ? '个模型' : 'models'}`, '🟡'];
            }
            const reason = st.cause || st.kind || (zh ? '已摘除' : 'off');
            return [label, reason, '🔴'];
          };
          // 普通渠道：DeepSeek Account 强制显示（账号渠道是常驻入口，不能因余额不足被摘就消失），
          // 其余被摘渠道照旧不显示。deepseek-official 被摘 → 不显示，不会出现两个 DeepSeek。
          // 用户只要 DeepSeek Account，配置里的 DeepSeek（deepseek-official）显式排除。
          const OFFICIAL_PID = 'deepseek-official';
          // 普通渠道全部显示，被摘的也列（0.1.25h）：由 makeRow 标红、说明列写失败原因，
          // 不再用 isDead 把它藏掉；只排除 deepseek-official。
          const channelRows = Object.values(PROVIDERS)
            .filter((p) => !isModelPool(p.provider) && p.provider !== OFFICIAL_PID)
            .map((p) => makeRow(p.provider));
          // 渠道池：只显示「已接入」（有启用账号）的。
          // 账号状态拿不到时（isLoggedInProvider 返回 null）不过滤，避免误杀。
          // 诊断（一次性）：记录每个池渠道的三项判定，看清 today 卡在哪。
          if (!globalThis.__poolDiagDone) {
            globalThis.__poolDiagDone = true;
            const todayDiag = Object.values(PROVIDERS)
              .filter((p) => String(p.provider).toLowerCase().includes('today'))
              .map((p) => `${p.provider}(pool=${isModelPool(p.provider)},dead=${isDead(p.provider,null)},logged=${isLoggedInProvider(p.provider)},label=${p.label})`)
              .join('; ') || '(PROVIDERS 里没有 today)';
            log(`[pool-diag] today: ${todayDiag}`);
            log(`[pool-diag] 全部池: ${Object.values(PROVIDERS).filter((p)=>isModelPool(p.provider)).map((p)=>p.provider).join(', ')}`);
            log(`[pool-diag] 账号状态: ${JSON.stringify(_acctStatus.data ?? null)}`);
          }
          // 渠道池：**全部显示，但没登录的不显示**（0.1.25e）。
          // 取所有池 = PROVIDERS 里的池 ∪ state 里被摘的池；
          // 按 isLoggedInProvider 过滤：判定未登录（false）的不列，
          // 状态拿不到（null）时保留，避免误杀。
          // 说明列复用 makeRow，口径与普通渠道完全一致。
          const poolIds = new Set(
            Object.values(PROVIDERS).filter((p) => isModelPool(p.provider)).map((p) => p.provider),
          );
          for (const v of Object.values(state)) {
            if (!v || typeof v !== 'object') continue;
            const pid = v.provider || String(v).split('::')[0];
            if (pid && isModelPool(pid)) poolIds.add(pid);
          }
          const poolRows = [...poolIds]
            .filter((pid) => isLoggedInProvider(pid) !== false)
            .map((pid) => makeRow(pid));

          // 失败详情：**渠道级摘除排前面**（0.1.25）。
          // 原来直接取 state 的前 12 条（插入序），一条渠道被摘后紧接着十几条
          // 模型级记录会把它挤下去——最该恢复的那条反而看不到恢复入口。
          // 现在渠道级（整条挂了）优先，模型级其次，各按时间倒序。
          const sortedState = Object.entries(state)
            .filter(([, v]) => v && typeof v === 'object')
            .sort((a, b) => {
              const sa = a[1].model ? 1 : 0;   // 渠道级 = 0（优先）
              const sb = b[1].model ? 1 : 0;
              if (sa !== sb) return sa - sb;
              return (b[1].at || 0) - (a[1].at || 0);
            });
          const failures = sortedState.slice(0, 12).map(([k, v]) => {
            const q = String(v.reasonText || v.reason || '').replace(/\s+/g, ' ').trim();
            /**
             * 短周期额度：把「N 分钟后再试」显式写出来。
             * 用户看到「额度耗尽」+ 一个时间戳，无法判断是 5 分钟还是明天 ——
             * 灵犀智点只冷却 15 分钟，得让人一眼看到「15 分钟后再试」。
             */
            const hint = v.policy === 'short'
              ? `${Math.max(1, Math.round(((v.retryAt ?? Date.now()) - Date.now()) / 60_000))} 分钟后再试`
              : '';
            return {
              title: `${labelOf(v.provider) || v.label || v.provider}${v.model ? ' × ' + v.model : ''}：${v.cause || v.kind || '已摘除'}`,
              subtitle: [hint, v.code ? `错误码 ${v.code}` : '', q.length > 90 ? `${q.slice(0, 90)}…` : q].filter(Boolean).join(' · '),
              trailing: v.until || formatTime(v.retryAt) || (v.policy === 'sticky' ? '需手动' : ''),
              tone: 'warn',
              action: { id: 'restore', args: { provider: v.provider } },
            };
          });
          // 切换历史：原来只显示 10 条，一轮连切二十多个渠道时会把关键记录挤掉。
          // 现在显示 20 条，并在说明列标明切换发生在哪一类内部（池↔池 / 普通渠道↔普通渠道），
          // 一眼能看出有没有串类。
          const hist = history.slice(0, 20).map((h) => {
            const fromP = h.fromId, toP = h.toId;
            const fromPool = fromP ? isModelPool(fromP) : false;
            const toPool = toP ? isModelPool(toP) : false;
            const cross = fromP && toP && fromPool !== toPool;
            const scopeTag = !fromP || !toP ? ''
              : cross ? (zh ? '⚠ 跨类切换' : '⚠ cross-type')
                : fromPool ? (zh ? '池 ↔ 池' : 'pool ↔ pool')
                  : (zh ? '普通渠道 ↔ 普通渠道' : 'channel ↔ channel');
            return {
              title: `${fromP ? labelOf(fromP) : (h.from || '—')} → ${toP ? labelOf(toP) : (h.to || '—')}`,
              subtitle: [scopeTag, h.reason ?? ''].filter(Boolean).join(' · '),
              trailing: new Date(h.at).toLocaleTimeString(),
              tone: cross ? 'warn' : 'info',
            };
          });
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
          emit({ channelRows, poolRows, failures, history: hist, current });
        };
        uiRefreshers.add(push);
        push();
        const timer = setInterval(push, 15_000); // 兜底轮询；切换/恢复由 refreshUi 即时触发
        if (timer.unref) timer.unref();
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
        // 双向对称：关掉就是不再发系统通知（长条不受影响，它是 App 内的）
        toggleNotify: () => {
          const pref = readNotifyPref();
          const next = pref.enabled === false;
          writeNotifyPref({ ...pref, enabled: next });
          log(`[panel] 切换通知 → ${next ? '开' : '关'}`);
          return { refresh: true, toast: next ? '切换时通知已开' : '切换时通知已关' };
        },
      },
    });

    // 输入框上方的临时 toast 条：切换瞬间显示 ⚠ 已切换 → XX，15 秒后自动隐藏。
    ctx.dshGo.strip('served', (scope, emit) => {
      const push = () => { try { pushInner(); } catch (e) { log('[strip] 状态条刷新异常:', e?.message ?? e); } };
      // 日志去重：渲染每秒一次，但同一文本只记一条，避免长条期间日志被刷屏
      const stripLastText = new Map();
      const pushInner = () => {
        const sid = scope?.sessionId ? String(scope.sessionId) : '';
        const rec = sid ? toasts.get(sid) : null;
        if (!rec || Date.now() - rec.at > TOAST_MS) { emit(null); stripLastText.delete(sid); return; }
        syncProviders(); // 名字实时：渠道改了名，长条下一拍就跟着变
        const full = fullToast(rec);
        const tick = Math.floor((Date.now() - rec.at) / SCROLL_MS);
        const text = scrollWindow(full, tick);
        emit({ text, icon: 'warning', tone: 'bad' });
        if (stripLastText.get(sid) !== text) {
          stripLastText.set(sid, text);
          log(`[strip] 渲染 sid=${sid.slice(0, 8)}… 「${text}」`);
        }
      };
      uiRefreshers.add(push);
      push();
      const t = setInterval(push, 1_000);
      if (t.unref) t.unref();
      return () => { clearInterval(t); uiRefreshers.delete(push); };
    });
  });

  // 引擎启动时补发上次错过（App 被杀/守卫卡住期间）的切换通知
  setTimeout(() => { void drainMissed().catch((e) => log('[notify] 启动补发异常:', e?.message ?? e)); }, 5_000);
}

// 测试用导出（不影响插件加载，cordis 只取 name 与 apply）
export { streamChannel, failoverStream, buildPool, classify, explain, isDead, extractErrorInfo, errorTag, markDead, syncProviders, labelOf, toastText, fullToast, scrollWindow, isModelPool, ensurePoolModels, chineseKey, readGroups, writeGroups, rankedChain, toastReason, resetErrors, isPoolFatalError, isRequestScopedError, sendPhoneNotify, deviceAwayFromApp, maybeNotifySwitch, projectNameOf, notifyBody, deadTarget, isRecoverableFailure, targetEfforts, adaptOptionsForGoal, PROVIDERS as _providers };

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

/**
 * **饱和敏感渠道：池组内强制串行**（2026-12-23）。
 *
 * Loomy 上游按「模型服务当前繁忙」（14003 模型饱和）挡回，池组并发 2 时
 * 实测 1.06 秒内连打 10 个模型（09:36:19.854 → 09:36:20.917），
 * 越打越容易撞饱和。这类渠道降到并发 1，用真实的 2~3 秒往返当间隔，
 * 比额外加 sleep 更省事也不会挂死调度。
 *
 * 只影响列的这几个渠道；其它池保持 POOL_GROUP_CONCURRENCY 的并发。
 */
const SATURATION_SERIAL_POOLS = new Set(['loomy']);
