# local-channel-failover（渠道自动切换）

dsh-go 原生插件：额度耗尽时**在当前这条消息里**直接换渠道，用户不用重发。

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


## 渠道池（liveOnly）

「不在 dsh-go 渠道配置里」的渠道（引擎/插件注入，如聚合源）按渠道池处理：

- 模型清单在**发消息那一刻**才向引擎要（`ensurePoolModels`），启动时零预拉
- 池内失败按模型摘除（30 秒短冷却），按清单顺序推进；**池内全部模型都失败才升级为整条渠道摘除**（清单未就绪时永不升级）
- 池内模型尝试顺序：**免费 → 同名 → 其它**（0.1.9 新增）
- 池与普通渠道**互相隔离**：池只切池，普通渠道只切普通渠道（0.1.9 新增）
- 池内临时失败也写回 `model/selection`（App 选择器看到真实模型），但起点固定用户原选
- 用户手动换模型时更新起点

## 失败判定（classify / explain）

只看**错误码 + 通用文案**两类证据，按优先级 12 类：

| # | 类别 | 判定依据（示例） | 动作 | 粒度 |
|---|---|---|---|---|
| 1 | 上下文超长 | `context_length_exceeded` / `maximum context` / 上下文 | pass | — |
| 2 | 参数错误 | `invalid_request_error` / 字段缺失 / 参数无效 | pass | — |
| 3 | 内容审核 | `content_policy_violation` / sensitive / 审核 / 违规 | switch+冷却 | 模型 |
| 4 | 模型不存在 | `model_not_found` / does not exist / 模型不可用 | switch+冷却 | 模型 |
| 5 | 账号受限 | account disabled/suspended/banned / 封禁 / 冻结 / 风控 | switch+粘性 | 渠道 |
| 6 | 密钥失效 | `invalid_api_key` / authentication / 401 / 密钥无效 | switch+粘性 | 渠道 |
| 7 | 并发超限 | too many concurrent / 并发 | switchTemp | 渠道 |
| 8 | 限流冷却 | `rate_limit` / 429 / retry after / 冷却 / free quota window | switchTemp | 渠道 |
| 9 | 额度类 | 今日额度用完 / 积分不足 / 余额不足 / 额度不足（402、insufficient_*） | switch | 渠道 |
| 10 | 地区受限 | region / unsupported country / 403 / 无权限 / 需要授权 / star 仓库 | switch+冷却 | 渠道 |
| 11 | 上游过载 | `overloaded_error` / 5xx / server busy / upstream error | switchTemp | 渠道 |
| 12 | 网络故障 | ECONNRESET/ETIMEDOUT/DNS/证书/TLS/fetch failed/超时 | switchTemp | 渠道 |
| 13 | 上游拒绝（兜底） | 其余 400–499（如 max_tokens 越界、路径 404） | switch+冷却 | 模型 |

> 第 13 类是兜底：落在 400–499 但匹配不上前面任何一类时，按「该模型在此渠道不可用」处理，5 分钟内不再重撞同一组合。以前这类会被判 `pass` 原样放行，导致每轮新消息都重撞同一个必然失败的上游。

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

## 日志

- 目录 `logs/`（插件根目录，与状态数据 `data/` 分开），按天一个文件 `failover-YYYYMMDD.log`
- 保留 7 天（写日志时顺手清理过期），单文件超 2MB 自动改名滚动
- 排查入口：`[start]`（起点与候选顺序）、`[fail]`（渠道/模型/状态码/判定动作/原文）、`[dead]`（摘除原因与恢复时间）、`[switch]`、`[reflect]`、`[models]`、`[options]`、`[view]`（弹窗渠道集合变化）

## 面板

输入框上方入口：

- **状态条**：常驻显示本会话**实际服务渠道**，切换瞬间推一条 ⚠ 长条（≤24 字，超长轮播；原因取服务器原文第一句中文，名字实时读）
- **「渠道」胶囊** → 面板

面板内容（5 个独立可折叠分区 + 顶部「刷新 / 全部恢复」）：

1. 本会话实际渠道（渠道名 / 模型 / 切换时间）
2. 模型链（实际生效顺序，含权重标注，链项可用状态）
3. 渠道状态（表格：渠道 / 说明 / 状态，只列自定义渠道，红绿圆点）
4. 模型分组（auto 分组展示，点多模型组可拆分写 user 覆盖）
5. 失败详情（结论 + 错误码 + 服务器原文 90 字 + 恢复时间，点一行可恢复）
6. 切换历史（最近 10 条，id 存历史、名字实时翻译）

分区展开状态持久化在 `data/panel-ui.json`。

## 数据文件

| 文件 | 作用 |
|---|---|
| `lib/index.js` | 拦截、判定、切换、面板 |
| `lib/adapter.js` | 消息/工具转换、SSE 解析 |
| `data/chain.json` | 模型链顺序（可选 weight），按 mtime+size 实时重读，改完立即生效不用重启 |
| `data/routing.json` | `sameFamily` 开关（默认 false），按 mtime+size 实时重读，改完立即生效不用重启 |
| `data/channels.json` | 手动覆盖：`{ "<provider>": { "pool": true\|false } }` |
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