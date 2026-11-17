# 第二轮截图源码核对（不在本机执行）

检查 e8c36c3 以及 ci/heavy-tests、feat/cross-section-2、fix/cvd-invalidation、
feat/screener-long-sums、feat/market-detail 当前源码；认证与基础地址相同。

| 项目 | 源码证据 | 结论/脚本处理 |
|---|---|---|
| 会话存储 | frontend/src/session.ts:3–8 | sessionStorage 的 sentinelperp.access-token，非空原始字符串；不是 localStorage 或 JSON/JWT 包装对象 |
| 会话恢复 | frontend/src/auth.tsx:14–19、67 | authHttp.baseURL=api.origin，GET /users/me；假 Bearer 会话由 mock 校验 |
| 认证返回 | auth.tsx:22–34、90–94 | username 字符串、expires_at 为 Unix 秒；后者直接用于自动退出的 setTimeout |
| V1 API | frontend/src/api.ts:13–16 | 默认 /api/v1，market/status/candles 等请求按此前缀 mock |
| M2 API | frontend/src/m2.ts:85–88 | 默认 /api，features/cross-section 与 rolling 按此前缀 mock |
| WS | frontend/src/market.ts:7–18 | 默认 /ws/market，构建显式指定 loopback WS host；routeWebSocket 不连接 upstream |
| 入口路径 | frontend/src/App.tsx:36–39 | / 跳到 /status，截面实际位于 /screener；脚本直接使用源码存在的 /screener |
| 页面标题 | frontend/src/pages/Screener.tsx 的 sg-title-row | 所有分支确实包含 h1 市场截面；Shell 仅隐藏自己的重复标题，没有移除页面 h1 |
| 内容就绪 | Screener.tsx 的 sg-page 与 data-symbol 行/卡片 | 改为等待认证成功、sg-page、BTC-USDT-SWAP 行；不再把标题当唯一就绪条件 |

旧 CI 只有 heading 超时和空 manifest，没有 DOM、浏览器 console 或最终 URL，
不能据此断言唯一触发原因。源码已经排除“键/路径或标题不匹配”的判断；发现夹具
expires_at=4102444800（2100 年）远超固定时钟，会传入超出正常定时器范围的延迟。
这可能触发浏览器/模拟时钟的溢出与立即清会话，是高概率原因；改为固定时钟后一小时，
同时给夹具加 0<TTL≤一天的校验，避免依赖超长定时器的具体处理方式。
下次 CI 的 failure JSON 将直接显示页面地址、会话是否存在、认证响应和异常，进一步
确认是否还有独立原因。本轮未在本机运行浏览器、测试、构建、Docker 或脚本。

每个宽度失败均独立尝试保存 full-page PNG、page.content() HTML、诊断 JSON，
某项证据保存失败不会阻止其他项；错误也写入 captureErrors。成功宽度同样保存诊断。
三个宽度全部尝试后统一失败，所有证据由原有 always artifact 步骤上传，并由
ci-results 精简收集器保留 .html/.png/.json。HTML 不会作为产品页面发布。


## Signal 榜单截图（代码待 CI 执行）

源码存在 `/rankings` 路由时，三个宽度 1440/1024/390 各增加 1h 正常榜单及
72h 全部不具备可用状态的截图。`rankings.json` 为固定合成夹具，仅在榜单发起的
截面请求中使用；保留既有截面/市场详情夹具。包含成交 INCOMPLETE、端点 STALE、
清算 MISSING；72h 的成交/清算全部 INCOMPLETE，缺少基期端点的价格/OI 为
ENDPOINT_MISSING，避免伪造端点 schema 不支持的 INCOMPLETE。
分析列表 mock 为 `GET /api/analysis`。加载状态按榜单自身 h1 和实际行等待，
72h 按排除原因等待；沿用各宽度失败 PNG/HTML/console/pageerror/URL 取证。
此任务未在本机运行任何测试、浏览器或构建。


## 系统状态设计快照（本机未执行）

1440/1024/390 各增加正常统计与 collector/hours 为 null 两套截图。
`pipeline.json`、`status-storage.json` 从提供的 minutes/hours/collector/storage
静态快照整理；不连接生产。按接口规则补入 latest_minute 所在的部分小时，并去掉
最早一小时，使热力图仍为 24 列。注入 15 个 book MISSING；用户已确认 15/289≥5%
的分钟格为 bad，而 15/17340 的窗口占比使整体判定为“注意”。
状态页单独固定为设计的 2026-11-17 02:03:38 UTC，同时让其 /users/me mock 的
会话到期时间在该时钟后一小时，避免与原有 11-09 夹具的会话时钟冲突。
其它页面夹具不变。沿用现有每档失败截图、HTML、console、pageerror 和 URL 取证。
