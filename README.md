# local-channel-failover（渠道自动切换）

dsh-go 原生插件：额度耗尽时**在当前这条消息里**直接换渠道，用户不用重发。

## 摘除粒度：账号级整条摘，模型级只摘模型（0.1.32）

**用户口径**：渠道池里不能用的模型，直接摘除掉，**不要整池删掉**——
池里模型多、来自不同上游，一个模型坏了不代表其它模型也坏了。

旧行为（0.1.31 及以前）有三个整池摘除入口，都已改掉：

| 旧触发点 | 旧行为 | 新行为 |
|---|---|---|
| `markDead` 里「模型全部试过」 | 模型全挂 → 整条渠道摘除 | **删掉**：池渠道不再做这个推断 |
| 连续 3 次空流 | 放弃该池剩余候选 | **删掉**：空流只摘当前模型，池里其它模型继续一个一个试 |
| `RE_POOL_FATAL` 含「模型不存在 / API 未发布 / 502」 | 一遇就整池失效 | **拆开**：这些是模型级/网关级，只摘当前模型 |

现在的判据：

| 信号 | 摘除范围 | 理由 |
|---|---|---|
| 所有账号均不可用 / 登录态已过期 / 未配置 PAT / 余额不足 / 账号被限制 | **整条渠道** | 账号坏了，池里每个模型都用不了 |
| 模型不存在 / 模型不可用 / API 未发布 / 网关已关闭 / 只支持白名单模型 | **只摘这个模型** | 只说明这个模型不行，池里别的照样能用 |
| 空流（HTTP 200 但没正文） | **只摘这个模型** | 只说明这个模型没出内容 |
| 限流 / 并发 / 过载 / 网络 / 推理档位 / 能力不匹配 | **只切不摘** | 临时的，过会儿自己好 |

配套改动：

- `deadTarget` 不再把池渠道一律降级成模型级——账号级信号（密钥失效/账号受限/余额）仍整条摘。
- `classify` 新增「模型不可用」类别，`RE_MODEL_UNUSABLE` 覆盖
  `Unsupported model` / `model_error` / `API does not exist or has not been published` /
  `模型已在网关中关闭` / `当前仅支持配置模型` / `该模型暂不可用` 等原文。
- **模型能力不匹配**（本次带了图，模型不支持）判成可恢复：模型没坏，
  摘掉会让后续纯文本请求也用不了。
- 临时类失败（限流/并发/过载/网络）的 scope 统一为 `model`，不再留 channel 级记录。
- 面板渠道池行显示「已摘 N 个模型」（🟡），池里还有能用的模型时不再标红。

## 硬约束（这版的核心设计）

1. **不修改 dsh-go 的任何文件** —— `cordis.patch.yml`、`package.json`、凭据文件全部只读。
2. **卸载插件后零影响** —— 没有端口、没有代理、没有配置改写，渠道本来就直连真实上游。
3. **代码零具体名称** —— 渠道名、模型名全部实时从引擎读取，不分发"只在这台机器能用"的版本；改渠道名立即生效，不用重启。

## 工作原理

引擎在每次模型请求前都会经过 `llm/stream` 拦截点，插件在这里插手：

```
你选「渠道 A / 模型 X」发消息
   ↓
插件判断：渠道 A 的模型 X 可用吗？
   可用   → 原样放行（零开销，与没装插件完全相同）
   不可用 → 插件当场按候选顺序切到其它真实渠道/模型
   ↓
第一个"出字"的渠道胜出 → 你直接看到回复
```

**提交规则**：在第一个正文出现之前，所有内容先缓存不外发。该渠道失败就整段丢弃、换下一个——客户端一个字节都没收到，所以切换是无痕的。「想了半天才撞额度墙」正是最该切的情况，思考内容不算已提交。

## 渠道清单来源（引擎优先）

| 数据 | 来源 | 说明 |
|---|---|---|
| 渠道 id / 显示名 | `ctx.llm.listProviders()` + `listConfigurableProviders()` | 每次刷新实时读；`displayName` → `name` → id，剥零宽字符 |
| 模型清单 | `ctx.llm.listModels(provider)` | 未注册渠道会 throw，try/catch 记 unknown |
| 配置兜底 | `$DSH_HOME/profiles/web/cordis.patch.yml` | 仅在引擎接口不可用时启用，并 `[providers] 引擎接口不可用` 日志报警 |
| 引擎注入渠道 | 配置里没有、引擎给的 | 标 `liveOnly`，作为渠道池处理 |

## 余额巡检（DeepSeek Account 账号余额）

「账号」页的充值余额 + 赠送余额（引擎服务 `deepseekAccount.getBalance`，与用量面板同源）合计 ≤ 0 时，
把 `deepseek-account` **整条渠道**摘除——池渠道也不豁免：余额是账号级的，不在池里逐个模型撞 402。

- 启动（服务就绪）查一次；发消息时按 5 分钟缓存复查；摘除后每 10 分钟复查，充值 > 0 自动回池。
- 接口读不到（未登录 / 报错）返回 null，**不据此摘除**；只动余额类记录，不碰密钥失效等人工恢复项。
- 面板「渠道状态」表把 DeepSeek Account 也列出来，说明列直接显示真实余额（可为负，如 `-¥3.50`），
  ≤ 0 红点、> 0 绿点，不拼恢复时间文字。

## 模型声明三态

判定「某渠道有没有某模型」不再是 `*` 兜底（旧的 `/models.length ? models : ['*']` 已删）：

| 状态 | 判定 | 候选等级 |
|---|---|---|
| `explicit` | 引擎 `listModels` 明确有该模型 | 一等 |
| `wildcard` | 配置显式写 `*` | 一等（排在 explicit 后） |
| `unknown` | 取不到模型清单 / 目录里无该模型 | 同层沉底，不排除 |

`unknown` 渠道撞 `model not found` 后记入 `data/learned.json`（key `provider::normModel(model)`，长期有效），面板可手动清除。

## 模型同族判定（零硬编码表）

只认**纯数字快照尾段**为同族：`deepseek-v4.1-flash-1017` 与 `deepseek-v4.1-flash` 算同一个模型；
`-mini` / `-pro` / `-free` / `-nvfp8` / `-omni` 这类语义后缀**不算**同族。

- `normModel()`：小写、剥所有 `vendor/` 前缀、`._ ` 统一成 `-`
- `relate(a,b)`：0=同名 / 1=快照号同族 / 2=同厂牌（默认关闭，`data/routing.json` 的 `sameFamily` 开关）/ 3=无关
- 分组结果落盘 `data/model-groups.json`：`{ auto, user }`，面板可手动拆分（写 `user` 段，优先级高于 `auto`）

## 候选池五层（buildPool）

```
层①：用户选的原渠道原模型
层②：同模型（relate=0 exact）的其它可用渠道，同层内 explicit > wildcard > unknown
层③：快照号同族（relate=1）
层④：同厂牌（relate=2），仅 data/routing.json 的 sameFamily=true 时开启
层⑤：data/chain.json 链上起点之后的渠道
```

- 去重 key 统一为 `provider::normModel(model)`
- 每次排序结果写日志（候选池构成 + 每项所属层与声明等级）
- **并发竞速**：一次最多同时发 6 路候选请求（`RACE_CONCURRENCY`），第一个出正文的胜出、其余整段丢弃；下层候选在上层未出结果时立即补位，不让名额空等慢响应
- **池↔池 / 普通渠道↔普通渠道**（0.1.9）：**两类互不干扰**，详见下节

## 空流详细错误（0.1.13）

空流不再是干巴巴一句「上游没有产出内容」，而是带上诊断信息（**全部中文**），
面板「失败详情」和切换长条都能看到：

```
上游没有产出内容 · HTTP 200 · 响应类型=text/event-stream · 数据块=0 个 · 结束原因=stop · 用量=10
上游没有产出内容 · 来源=引擎派发 · 返回片段=2 个 · 片段类型=reasoning-delta · 只有思考没有正文
```

可诊断的信号：HTTP 状态、响应类型、SSE 数据块数、是否「只有思考没有正文」、
结束原因（finish_reason）、用量、以及前几条原始 chunk 片段。
直连渠道（`streamChannel`）和引擎派发渠道（`dispatchChannel`）两条路都覆盖。

## 连续空流不再摘整条池（0.1.32 废除）

历史：0.1.12 的「连续空流判整池失效」只在运行时跳过剩余候选（`abandonGroup`），
0.1.13 又补上 `markDead(整条池, scope=channel)`。

**0.1.32 全部废除**：空流只说明**当前这个模型**没出内容，池里其它模型还没被试过。
旧逻辑「连续 3 次空流 → 放弃该池剩余候选 → 整池摘除」等于
「一个模型不响 → 整个池消失」。

现在：空流 → **只摘这个模型**（模型级记录），池里剩下的模型**继续一个一个试**。

## 被摘的池不再从面板消失（0.1.25）

**根因**：池渠道（today / workbuddy / codearts 这类引擎注入的渠道）不在
`cordis.patch.yml` 配置里，只能靠 App「选择模型」目录（`modelCatalog()`）补进内存。
而目录补齐只在用户打开弹窗时发生；引擎重启后初始化那次主动拉取又常在引擎就绪前
静默失败。结果：重启后头一段时间 PROVIDERS 里只有 17 个配置渠道，
面板「渠道池」表空缺，被摘的池要「过一会儿」才显示出来。

0.1.25 的修法（四件套）：

1. **每 20 秒主动拉目录**：池渠道进内存不再依赖用户打开弹窗。
2. **摘除记录落盘 `pool` / `label` 字段**：渠道即使从目录里消失，
   `isModelPool()` 也能从 state 反推它是池，面板照样列出这一行。
   旧记录在目录同步时自动迁移补标记。
3. **面板取并集**：`PROVIDERS 里的池 ∪ state 里被摘的池`；
   普通渠道同样改成 `∪ state 渠道级记录`——被摘的渠道不整条消失，
   状态列标红、说明写原因。未接入账号的池也只是标黄说明，不再藏掉。
4. **失败详情排序**：渠道级（整条挂了）优先且按时间倒序——原来取
   插入序前 12 条，一条渠道被摘后跟十几条模型级记录会把它挤到看不见。

附带加固：

- 整池摘除时同步清掉该渠道的模型级冗余记录（渠道级 isDead 命中后它们
  不起作用，白占 `STATE_MAX_ENTRIES=200` 条数、刷屏失败详情）。
- `state.json` 两代备份轮转（bak → bak2）：任何时刻至少保留一份
  上一个已知良好版本；`readJsonWithRecovery` 三级回退。
- `isDead()` 结果毫秒级缓存：目录过滤一次要判几十个渠道，原来每次都
  对 state 做 O(n) 同族遍历；state 变更时缓存整体失效。
- 删掉面板每 15 秒白算一遍的死代码 `rows`（定义了但从未 emit）。
- `syncFromCatalog` 同步目录的模型清单进内存（之前只在新加渠道时取一次，
  渠道加/减模型后面板的「N/M 个模型可用」长期与实际不符）。

## 面板：普通渠道与渠道池分开（0.1.13）

面板拆成两张表：**普通渠道** / **渠道池**，各自的红绿点、说明、恢复时间。
显示的渠道与 App「选择模型」弹窗**保持一致**：弹窗用 `isDead(provider, null)`
隐藏整条被摘的渠道，面板照搬同一判断——不自己造「没登录」之类的规则。
被摘渠道的恢复仍在「失败详情」一节（从 state 全量读），功能没丢。

## 账号级失效的判据（0.1.32 收窄）

**只有账号级信号**才判整池失效，立刻放行下一个池，不用把该池剩下的模型试完：

| 信号 | 实测原文 |
|---|---|
| 所有账号均不可用 | `模型 X 所有账号均不可用` / `全部账号均被安全策略拦截（HTTP 403）` |
| 登录态已过期 | `Today 登录态已过期：请把 Today App 挂小窗保持前台` |
| 未配置凭据 | `未配置 Qoder PAT` / `no signed-in WorkBuddy account found` |
| 余额不足 | `Insufficient Balance` / `额度已用尽` / `积分不足` |
| 账号被临时限制 | `检测到异常调用或非官方客户端访问，账号已临时限制使用` |

**已从整池判据里移出的**（0.1.32）——它们只说明**当前这个模型**不行，
只摘这个模型，池里其它模型继续一个一个试：

| 原信号 | 实测原文 | 现在归到 |
|---|---|---|
| 模型不存在 / API 未发布 | `qoder: " (112/model_error)` / `The API does not exist or has not been published` | 模型级 → 只摘模型 |
| 网关 / 传输故障 | `502 Bad Gateway` / `sse transport error: terminated` / `fetch failed` / `上游异常` | 临时 → 只切不摘 |
| 连续空流 | HTTP 200 但没正文 | 模型级 → 只摘模型 |

**请求级错误**（**不判池死**，换池也没用）：

- `Attachment object is missing.`
- `Image request maxBytes must be a positive integer.`
- `读取图片附件失败（sha256:...）`
- `This operation was aborted`（用户取消）

这类错误实测都是 200/500（不是 400/422），所以老逻辑认不出来，会被误当成池级失效——
现在单独排除，既不切池也不判池死。

**池内并发上限** 2（`POOL_GROUP_CONCURRENCY`）：账号级信号出现时最多浪费 2 个请求。

## 面板：已接入过滤 + 失败原因（0.1.16）

**渠道池只显示已接入（已登录）的渠道**：判据走引擎官方接口，不写死名字——

1. `connection.rpc.call('/api', 'channel-pack', { method: 'provider.status' })`
   → `accounts.enabled > 0` = 已接入（覆盖 CodeArts/WorkBuddy/Qoder/TRAE/Raccoon 等账号池渠道）；
   channel-pack 里有模型目录但无账号（cline/zcode/gemini/officeace/accio/豆包）= 未接入，不显示。
2. 不在 channel-pack 账号池的独立插件渠道（如 QwenWork）→ `llm.listModels()` 兜底，
   能列出模型 = 已接入。

状态缓存 30 秒，启动时拉一次 + 定时刷新。全部拿不到时不过滤（避免误杀）。

**手动覆盖**（0.1.17）：引擎接口判断不准的渠道（如 Today AI 用自有登录、
不在 channel-pack 账号池），可在 `data/channels.json` 里写
`{ "<id>": { "loggedIn": true } }` 强制视为已接入；`false` 则强制隐藏。
本机已给 `today` 配 `loggedIn:true`。

**说明列统一口径**（0.1.23）：可用渠道一律显示「正常」，失败渠道只显示**失败原因**
（余额不足/额度耗尽/上游无内容…），不再拼「N/N 模型」「已摘 N 个模型」「重试时间」。
恢复时间在下方「失败详情」区，各司其职。DeepSeek Account 仍显示真实余额（¥0.00）。

**诊断日志保留**（0.1.23）：`[iface-diag]` / `[names-diag]` / `[acct-diag]` /
`[pool-diag]` / `[catalog]` 一次性输出，排查渠道清单与账号状态时看它们。

## 渠道池 = 插件安装的渠道（0.1.14）

**重新定义**：渠道池只认**插件安装的渠道**；引擎自带的供应商不算。

引擎的 `listProviders()` 会把所有内置供应商（baseten / cerebras / google / nvidia /
openai / deepseek …）都列出来，早先直接注入 PROVIDERS，导致面板渠道池里塞满
`baseten`、`cerebras`、`cloudflare-ai-gateway` 这些无关项。

判定只用 **dsh-go 引擎接口**，不读源码、不写死名字（换机器也准）：

| 接口 | 语义 | 用途 |
|---|---|---|
| `listConfigurableProviders()` | 所有声明过的 provider；`declared=false` = 内置供应商 | 排除内置；`declared=true` 的插件渠道纳入 |
| `listProviders()` | 已注册路由 | 补充名字 |

所以（0.1.18 修正）：
- 内置供应商（baseten/google/openai/deepseek…）：`declared=false`，排除
- 插件渠道（含 Today AI 这种只在目录里、不在注册路由的）：`declared=true`，纳入
- 未登录渠道（Gemini Code Assist/豆包/Accio/ZCode/OfficeACE）：由面板账号状态过滤（`provider.status`）
  ——**不在这里按接口排除**，否则 Today AI 这种自有登录的也会被误删

> 0.1.18 之前只认 `listProviders()`，导致 Today AI（能派发但不在注册路由）缺失。
> 现在渠道池纳入所有 `declared=true` 的插件渠道，未登录的交给账号状态过滤。

**0.1.22 关键修正**：实测本机 dsh-go 的 `llm.listProviders()` /
`listConfigurableProviders()` **都返回 0 个**（`[iface-diag]` 证实），
但 `sessionController.modelCatalog()` 能列出 App 实际显示的全部渠道。
所以最终以 **modelCatalog 为准**补齐 PROVIDERS（引擎注入的 Today AI 等靠这里进来），
`engineNames()` 只作补充。启动后主动拉一次 catalog（不等用户打开选模型弹窗），
`syncProviders` 重解析配置时保留 catalog 补进来的渠道，不再被 `loadProviders()` 清空。

`DeepSeek`（`deepseek-official`）和 `DeepSeek Account`（`deepseek-account`）是引擎内置账号渠道，
不算渠道池——`channels.json` 标 `pool:false`，归到**普通渠道**一节。

## 池 ↔ 池 切换（0.1.9）

**按类别隔离，池与普通渠道永不串线**：

| 起点 | 可切到的目标 |
|---|---|
| 渠道池（配置外注入的 liveOnly 渠道） | **只切渠道池**（本池 → 下一个池） |
| 普通渠道（写在 cordis.patch.yml 里的） | **只切普通渠道**（原行为不变） |

**池内切换顺序：免费模型 → 同名模型 → 其它**

- 免费判定：模型名带 `-free` / `:free` 标记，或命中本机免费池清单
  （`$DSH_HOME/our-free-model/catalog.json` 的 `entries` + `kiloRows` id，按 mtime 缓存，改完立即生效）。
  引擎的 `listModels` 不返回价格字段，所以只认这两个可靠信号，不猜。
- 同名 = `relate=0`（名字完全一致），快照号同族（`relate=1`）再其次，其余按清单原序垫底。

**组屏障：池内全部模型都不通过，才切下一个池**

- 候选按 `group` 分组：池渠道 → `pool:<池id>`；普通渠道 → `ch:<渠道id>`（每渠道自成一组，原并发竞速语义不变）。
- 竞速填充时**同一时刻只放行一个池组**：该池组的候选全部失败后，才放行下一个池组。
- 这条是硬保证——不会出现「池 A 还没试完就落到池 B」。
- 池内全挂 → 整条池摘除（既有逻辑）→ 自动切下一个池。

实测日志：

```
[dead] 池X 模型全部试过（3 个）→ 整条渠道摘除
[group] pool:pool-y 整组失败 → 放行下一组
[fail] 池Y / y1 ...
```

## 目标池清单必须先拉（0.1.11）

**建候选之前，先把所有候选池的模型清单拉到手**（`ensurePoolCatalogs`）。

不拉清单的后果很隐蔽：池渠道是引擎注入的，配置里没有模型清单，
没拉过清单的池 `models` 停在 `['*']` 通配 → `modelNameFor` 会**原样返回起点渠道的模型名**。

实测症状：从 Qoder (中国版) 切到 Loomy (讯飞)，发过去的却是 Qoder 的 `qfmodel`——
Loomy 根本不认识这个模型，必然失败；App 里表现为「已切换 → Loomy (讯飞)」，
但**讯飞标签页里一个模型都没勾选**（实际服务的是个不存在的模型）。

日志证据：

```
[race] 胜出 Loomy (讯飞) / qfmodel     ← 模型名是 Qoder 的，不是讯飞的
[models] Loomy (讯飞) 本次请求读到 10 个模型   ← 这行只在起点池出现，目标池没拉
```

配套修的两处：
1. `ensurePoolModels` 拉到清单后递增 `providersVersion`——候选缓存键带它，
   不递增就会拿到「清单还是 `['*']`」时算出的旧候选。
2. `ensurePoolCatalogs` 把**所有**池（不只起点池）的清单都拉到手，
   否则「池 A → 池 B」时 B 的清单还是没有。


## 渠道池（liveOnly）

「不在 dsh-go 渠道配置里」的渠道（引擎/插件注入，如聚合源）按渠道池处理：

- 模型清单在**发消息那一刻**才向引擎要（`ensurePoolModels`），启动时零预拉
- 池内失败按模型摘除（30 秒短冷却），按清单顺序推进；**池内全部模型都失败才升级为整条渠道摘除**（清单未就绪时永不升级）
- 池内模型尝试顺序：**免费 → 同名 → 其它**（0.1.9 新增）
- 池与普通渠道**互相隔离**：池只切池，普通渠道只切普通渠道（0.1.9 新增）
- 池内临时失败也写回 `model/selection`（App 选择器看到真实模型），但起点固定用户原选
- 用户手动换模型时更新起点

## 失败判定（classify / explain）

只看**错误码 + 通用文案**两类证据，按优先级 14 类：

| # | 类别 | 判定依据（示例） | 动作 | 粒度 |
|---|---|---|---|---|
| 1 | 上下文超长 | `context_length_exceeded` / `maximum context` / 上下文 | pass | — |
| 2 | 参数错误 | `invalid_request_error` / 字段缺失 / 参数无效 | pass | — |
| 3 | 内容审核 | `content_policy_violation` / sensitive / 审核 / 违规 | switch+冷却 | 模型 |
| 4 | 模型不存在 | `model_not_found` / does not exist / 模型不可用 | switch+冷却 | 模型 |
| 5 | **模型不可用**（0.1.32 新增） | `Unsupported model` / `model_error` / API 未发布 / 网关已关闭 / 只支持白名单模型 | switch+冷却 | 模型 |
| 5b | **模型能力不匹配**（0.1.32 新增） | `does not support image input` / 不支持图片输入 | switchTemp | 模型 |
| 6 | 账号受限 | account disabled/suspended/banned / 封禁 / 冻结 / 风控 | switch+粘性 | 渠道 |
| 7 | 密钥失效 | `invalid_api_key` / authentication / 401 / 密钥无效 | switch+粘性 | 渠道 |
| 8 | 并发超限 | too many concurrent / 并发 | switchTemp | 模型 |
| 9 | 限流冷却 | `rate_limit` / 429 / retry after / 冷却 / free quota window | switchTemp | 模型 |
| 10 | 额度类 | 今日额度用完 / 积分不足 / 余额不足 / 额度不足（402、insufficient_*） | switch | 渠道 |
| 11 | 地区受限 | region / unsupported country / 403 / 无权限 / 需要授权 / star 仓库 | switch+冷却 | 渠道 |
| 12 | 上游过载 | `overloaded_error` / 5xx / server busy / upstream error | switchTemp | 模型 |
| 13 | 网络故障 | ECONNRESET/ETIMEDOUT/DNS/证书/TLS/fetch failed/超时 | switchTemp | 模型 |
| 14 | 上游拒绝（兜底） | 其余 400–499（如 max_tokens 越界、路径 404） | switch+冷却 | 模型 |

> 第 14 类是兜底：落在 400–499 但匹配不上前面任何一类时，按「该模型在此渠道不可用」处理，5 分钟内不再重撞同一组合。以前这类会被判 `pass` 原样放行，导致每轮新消息都重撞同一个必然失败的上游。

**粒度列 = 摘除范围**（0.1.32）：标「模型」的只摘**这一个模型**，池里其它模型继续用；
标「渠道」的整条摘除（账号坏了，池里每个模型都用不了）。
临时类（switchTemp）只切不摘，落盘前被 `isRecoverableFailure` 拦下。

> 第 5 类与第 5b 类的区别很重要：`Unsupported model` 是**这个模型**上游没有 → 摘掉；
> `does not support image input` 是**这次请求带了图**、模型本身没坏 → 不摘，
> 否则后续纯文本请求也用不了这个模型了。

**额度恢复策略（看上游措辞，不写死站点）**：

- 文案含**余额**类（余额/账户余额/`insufficient balance`/`insufficient funds`）→ `sticky`：6 小时自动重试，充值后自动回池
- 文案含**积分/点数/每日/签到/重置/0点** → `daily`：次日 0 点自动探测，通过即回池
- 其余额度类默认 `daily`
- 面板「说明」列显示 `12:00 AM`（daily）或 `06:21 PM 重试`（其它类型），不写死站点名单

## chain.json 的 weight 字段

`data/chain.json` 每项可加可选 `weight`（数字）：不写保持文件顺序；有显式 weight 时大权重优先，同权重按「上次用过的下一个」轮换起点（不写配置也能平滑轮换）。面板「模型链」展示实际生效顺序（带 `(权重 N)` 标注）。

```json
[
  { "provider": "custom-a", "model": "deepseek-v4.1-flash", "weight": 3 },
  { "provider": "custom-b", "model": "deepseek-v4.1-flash", "weight": 2 }
]
```

## 自动恢复探测

- 每 10 分钟扫一遍所有到期的摘除记录（`tickAutoProbe`）
- daily 类等下一个 0 点；sticky/cooldown 类 6 小时自动重试；限流类取服务器写明的恢复时间
- 探测通过即回池，失败按策略等下一轮；不区分"签到/充值"——探测比写死站点名单可靠
- 内容审核拦截：立刻用中性内容（ping）自检，连 ping 都被拦 → 渠道整体摘除，不是输入问题

## 系统通知（0.1.26，App 在后台或息屏时才发）

切换发生在插件内部，用户没有操作。App 在前台亮屏时输入框上方那条长条就够了；
但 App 退到后台、或者手机已经息屏，那条长条谁也看不见——用户回来只会发现模型变了，不知道为什么。

- **什么时候发**：切换成功那一刻查一次设备状态。
  `dumpsys power` 的 `mWakefulness` 不是 `Awake`（息屏 / 熄屏）→ 发；
  前台 `topResumedActivity` 不是 `io.github.ccch1mneyyy.dsh_app`（后台）→ 发；
  查询走 root 桥，一次往返约 0.2 秒，只在切换时查，不轮询。
  拿不准（root 桥离线 / 超时 / 输出对不上）时**按发处理**——宁可多一条，也别让渠道被悄悄换掉却毫无记录。
- **怎么发**：直连 App 自己起的手机桥（`/var/lib/dsh-app/phone/bridge.json` 的 unix socket），
  调它的 `notify` 工具。通知归属 DSH Go、点一下回到 App，不依赖 root 权限，也不改 App 任何文件。
- **文案结构**（系统通知栏最多显示三行，所以标题用了项目名，正文只留两行）：

  ```
  渠道插件能否走dshgo通知      ← 第一行（标题）：自动识别的项目名（会话标题；没起名退回工作目录名）
  余额不足                     ← 第二行：错误详情（本次切换的原因，没原因就不占位）
  免费Token → 签到－魔塔        ← 第三行：渠道 → 渠道
  ```

  第三行只有两种：

  | 切换情形 | 第三行 |
  |---|---|
  | 普通渠道 → 普通渠道、渠道池 → 渠道池 | `渠道 → 渠道` |
  | 同一个渠道池内换模型 | `模型 → 模型` |

  普通渠道与渠道池不互通（`buildPool` 里 `isModelPool` 不同直接跳过），不存在跨类切换，所以没有第三种分支。判据是 provider 是否相同，不看显示名（两个池重名时仍按渠道切换写）；每行都强制单行显示、超长截断，不会自己折行挤掉第三行。
- **渠道名自动识别**，不写死任何渠道：引擎 `listProviders`/`listConfigurableProviders` 的显示名 →
  App「选择模型」目录的 `group.name` → `cordis.patch.yml` 的 `displayName` →
  摘除记录 `state.json` 里存过的历史名 → 最后才退回 id。换机器、改渠道名都跟着变。
- **去重**：同一会话 30 秒内最多一条；一次请求连切几次只留最新。
- **开关**：面板顶部「✓ 切换时通知」，状态存在 `data/notify.json`；关掉只影响系统通知，App 内长条照常。
- **写文件**：只写 `data/notify.json`（开关）。
- **实测边界**（本机 Xiaomi / Android 17 / DSH Go 1.5.0）：

  | 场景 | 结果 |
  |---|---|
  | App 前台亮屏 | 不发（长条已够用） |
  | App 切后台、亮屏 | ✅ 发出并入栏 |
  | 后台 + 息屏 15 秒 / 60 秒 / 120 秒 | ✅ 全部发出并入栏 |
  | 刚熄屏 2 秒内 | 可能回「手机操控被系统中断（熄屏或无障碍断开）」；插件会自动隔 2 秒、4 秒各重试一次 |

  > 补充实测：手动按电源键熄屏、`input keyevent KEYCODE_SLEEP` 熄屏后立刻发，两种都一次成功。
  > 真正会触发中断的是**熄屏前高频查 `dumpsys`**（把手机桥搅进「等下一轮重新确认」的堆积状态），
  > 正常使用时插件只查一次状态、发一次通知，不会形成这种干扰。

  root 桥 `cmd notification post` 不可用：`shell` / uid 0 / uid 2000 的 `POST_NOTIFICATION` 都是 `ignore`，
  `appops set` 改不动，命令只打印不回栏。所以只有手机桥这一条路。
- **锁屏显示**：需要系统「锁屏显示通知」与「锁屏显示静默通知」都开
  （`secure lock_screen_show_notifications`、`secure lock_screen_allow_private_notifications`、
  `secure lock_screen_show_silent_notifications` 均为 1），否则通知只在解锁后可见。

## 日志

- 目录 `logs/`（插件根目录，与状态数据 `data/` 分开），按天一个文件 `failover-YYYYMMDD.log`
- 保留 7 天（写日志时顺手清理过期），单文件超 2MB 自动改名滚动
- 排查入口：`[start]`（起点与候选顺序）、`[fail]`（渠道/模型/状态码/判定动作/原文）、`[dead]`（摘除原因与恢复时间）、`[switch]`、`[reflect]`、`[models]`、`[options]`、`[view]`（弹窗渠道集合变化）

## 切换长条

- **状态条**：常驻显示本会话**实际服务渠道**，切换瞬间推一条 ⚠ 长条（≤24 字，超长轮播；原因取服务器原文第一句中文，名字实时读）
- **「渠道」胶囊** → 面板

长条原因取「**本轮第一个真实失败**」的结论（余额不足 / 今日额度用完 / 密钥失效 / 限流冷却…）。

> 0.1.10 修的坑：一次请求可能连着试几十个候选（池内换模型 + 换池），
> 原实现每次失败都覆盖原因，最后常停在「空流」这种没信息量的失败上，
> 长条就只剩「已切换 → 某某」，看不到为什么切。
> 现在保留第一个真实错误，空流不再覆盖它；直切（渠道已摘除）路径也会带上当初摘除的原因。
> 实在取不到原因时兜底「渠道不可用」，长条不留空。

## 面板

输入框上方入口：

- **状态条**：常驻显示本会话**实际服务渠道**，切换瞬间推一条 ⚠ 长条（≤24 字，超长轮播；原因取服务器原文第一句中文，名字实时读）
- **「渠道」胶囊** → 面板

面板内容（5 个独立可折叠分区 + 顶部「刷新 / 全部恢复」）：
1. 本会话实际渠道（渠道名 / 模型 / 切换时间）
2. 模型链（实际生效顺序，含权重标注，链项可用状态）
3. 渠道状态（表格：渠道 / 说明 / 状态，**池与普通渠道都列**，说明列标明「渠道池 / 普通渠道」；0.1.10 原来只列普通渠道，池被整条摘除后这张表里看不到痕迹）
4. 模型分组（auto 分组展示，点多模型组可拆分写 user 覆盖）
5. 失败详情（结论 + 错误码 + 服务器原文 90 字 + 恢复时间，点一行可恢复）
6. 切换历史（最近 **20** 条，说明列标明「池 ↔ 池 / 普通渠道 ↔ 普通渠道 / ⚠ 跨类切换」；0.1.10 原来只 10 条，一轮连切二十多个渠道会把关键记录挤掉）

分区展开状态持久化在 `data/panel-ui.json`。

## 数据文件

| 文件 | 作用 |
|---|---|
| `lib/index.js` | 拦截、判定、切换、面板 |
| `lib/adapter.js` | 消息/工具转换、SSE 解析 |
| `data/chain.json` | 模型链顺序（可选 weight），按 mtime+size 实时重读，改完立即生效不用重启 |
| `data/routing.json` | `sameFamily` 开关（默认 false），按 mtime+size 实时重读，改完立即生效不用重启 |
| `data/channels.json` | 手动覆盖：`{ "<provider>": { "pool": true\|false, "loggedIn": true\|false, "quotaPolicy": "daily"\|"sticky" } }`。本机把 `deepseek-account`/`deepseek-official` 标成普通渠道（`pool:false`），给 `today` 标 `loggedIn:true`（自有登录、引擎接口判断不准） |
| `data/state.json` | 摘除状态（渠道 id + 服务器原文，不存名字快照） |
| `data/switch-history.json` | 切换历史（最近 50 条，只存 id） |
| `data/learned.json` | unknown 渠道撞 model not found 的学习记录 |
| `data/model-groups.json` | 模型分组（auto 自动 + user 人工覆盖） |
| `data/panel-ui.json` | 面板分区折叠状态 |
| `data/logs/` | 按天日志（保留 7 天） |

## 选中项同步

插件在渠道一有响应时就把 `model/selection` 写成实际服务渠道（`reflectSelection`，失败按 150/300ms 重试两次）；池内换模型也写回（起点不漂移）。App 模型胶囊/选择器据此实时跟随。

## 关闭 / 卸载

```bash
# 临时关闭：从 profile 的 bundles 移除后重启引擎
# 彻底卸载：
dsh plugin --profile web remove local-channel-failover
```

关闭后 dsh-go 完全照旧——插件从未改动过它的任何文件。

## 已验证（本机）

- 分类判定 12 类场景全部正确（额度/key/模型/审查/限流/并发/地区/过载/网络/上下文/参数）
- 直连真实渠道产出正确 chunk（正文、usage、finish）
- 端到端：从余额不足的渠道出发，一次请求内自动切到可用渠道并成功返回正文
- 摘除记录 `retryAt` 正确指向次日 00:00:05（daily）/ 6 小时后（sticky）
- 池渠道：发消息时才拉模型清单、顺序推进、一圈即停、整条升级判定不误伤
- 模型分组 71 组落盘、面板拆分写 user 覆盖生效
- `chain.json` weight：无 weight 保序、有 weight 大权重优先、同权重轮换
- 池↔池隔离：池出发只含池、普通渠道出发只含普通渠道，两类互不干扰（0.1.9）
- 池内顺序：免费 → 同名 → 其它（0.1.9）
- 组屏障：池X 三个模型全挂后才放行池Y，不会提前落到下一个池（0.1.9）