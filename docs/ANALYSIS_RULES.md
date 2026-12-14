# 规则优先分析 v1（后端）

> 后端规则与解释接口继续保留。下文的规则页交付与发布记录为历史资料，旧规则页书签现跳转到合约详情。

第一步后端已部署（main c9a733b）；本分支新增规则页面与提示词 v2，待部署。
旧 `/api/analysis/create`、案例与机会流程保留。
规则结论由纯函数生成，AI 只能解释。所有新接口都需要现有认证。

## 判定和缺失语义

`backend/analysis/rules.py` 集中定义版本和阈值，输入复用 60/1440 分钟滚动特征。
AND 使用 Kleene 逻辑：任一有效条件为假就确定未触发；否则未知输入导致数据不足；
全部为真才触发。背离规则对两个 AND 分支做 OR。
四象限亦遵循这一全局约定：有效价格在带内、OI 未知时为未触发，标签仍为 NULL；
只有两个输入都有效且至少一个在带内，标签才为 `neutral`。1h 分类不影响 24h 结论。
四种标签 `P+O+`、`P+O-`、`P-O+`、`P-O-` 分别代表新多入场、空头回补、
新空入场、多头离场。

`ok=None` 用于非有效输入（VALID/ZERO 以外）；非有效值显示 NULL，状态原因保留。
原始 NULL 状态标记为 `NULL`，不转成有效零。成交额为零且成交有效或 ZERO 时，
数学比率仍是 NULL；用于展示的流量条件为 ZERO、value=0.0、ok=false，
no_flow=true；成交额信息条件也是 ZERO（ok=true）。
成交额信息条件不参与 AND。

## 快照与指纹

`GET /api/analysis/rules?symbol=...&time=...` 无写入、无 AI。
显式时间必须是带时区、已过去的完整分钟；无数据 404，非最终行 409，错误输入 422。
默认时间只在最新完整分钟之前三小时内查找原始最终行，找不到则返回 404；
从找到的最近原始最终行向前最多 120 分钟寻找滚动 24h 最终行。
滚动结果可能为缺失分钟合成行，因此还校验目标原始行存在且最终。
候选一次批算，绝不逐分钟查询；共享 rolling_read helper 使用原有两条滚动 SQL，
传入既有深度阈值和相同 now。funding 的七天历史也参与原有最终性判定。

所有读取处于只读 repeatable-read 事务；显式时点三条 SQL，默认时点四条。
默认时点质量查询覆盖额外 120 分钟以筛选候选，随后严格截成 `(T−24h,T]`。
小时序列按 UTC 整点分桶，两端允许部分小时（最多 25 点）；空小时为 NULL。
价格列没有单独状态列，使用有限 price_close；持仓需 oi_status=VALID；
净主动额需 trade_status=VALID，ZERO 是有效零。取每小时最后有效价格/持仓、
有效净主动额之和，不填充前值。

质量分母是完整 1440 分钟，区分已存在行、最终行、缺行；除七个要求来源外也列出
liq，从而保留 NONE_OBSERVED 有效结果。trade 的 VALID/ZERO、liq 的
OBSERVED/NONE_OBSERVED 有效，其他来源仅 VALID 有效。
每来源保留各状态计数，整体列出最多十个异常分钟及来源；原始 NULL 状态与缺行 MISSING 区分。

SHA-256 输入恰为 rules_version、symbol、time、rules、series、quality，使用
Pydantic JSON 模式的 UTC 时间，字典键排序、无空白、UTF-8、Python repr 浮点编码，
禁止 NaN/Infinity。不含读取耗时或生成时间。同一输入重现同一指纹，状态/数值改变
会改变指纹。v1 使用完整快照（含 fingerprint）作为归档输入；v2 使用下述格式化模型视图。

## 解释归档

`POST /api/analysis/explanations` 接受 symbol 和可选 time，已完成命中返回 200、
cached=true；其余返回 202。唯一键包含 symbol/time/fingerprint/prompt_version/
provider/model。失败行显式重试、过期 running 行自动恢复；输入不被重写。
`GET /api/analysis/explanations?limit=20` 返回存档输入中的触发/不足计数。
`GET /api/analysis/explanations/{id}?include_input=true` 才披露完整模型输入，
默认和列表响应不含 input 字段，也不披露内部 owner/lease。
AI 未配置时解释接口返回 503 `AI 服务未配置`，规则接口仍可用。

PROMPT_VERSION=v1；明确要求简体中文回答。输出有界、禁止额外字段，
不允许模型返回新规则结论。
所有提供商温度为 0：DeepSeek 关闭 thinking 并用 function_calling；OpenAI
默认 structured output；Claude 强制 explanation tool。旧分析调用参数保持原样。
存档不包含 API key/base URL，错误仅存通用短文案，日志不记录异常正文。
并发和旧分析共享 semaphore；队列有上限。领取后租约覆盖超时加 30 秒，写回带
owner 围栏。30 秒恢复轮询；服务关闭先完成持久化 admission，再取消 worker。
若配置中的 provider/model 或部署的 prompt_version 已改变，旧任务失败，
不以新模型/提示词生成冒充旧版本的存档。

## 部署与验证

先执行 `scripts/migrate_analysis_explanations.sql`，再部署 API；不重启 collector。
表为普通表，无 hypertable、保留策略或历史回填。全新库 init 镜像一致。
回滚先停用新 API，再执行对应 rollback（会删除解释存档，不影响分钟特征）。
CI 按新增 migrate/rollback 文件名发现并运行 migrate→rollback→migrate。

本机未运行测试、构建、npm、Docker、数据库查询或 AI 请求。
新增测试代码覆盖规则阈值/真实样例/未知、快照指纹/最终性/候选/质量/空小时、
mock 耗时与查询次数、归档命中/恢复/竞争/版本键/脱敏、三个提供商参数、
API 认证/409/404/422/429/503/input 披露、迁移与 init 镜像契约。
耗时测试只记录 mock 值，不冒充真实数据库或提供商性能结论，实际运行由 CI 完成。

## 第二步：规则页与提示词 v2（代码完成，待 CI 验证/部署）

`/feature-analysis?symbol=BLUR-USDT-SWAP&time=2026-11-19T07:45:00Z`
使用 URL 保存合约与 UTC 分钟；缺省 BTC、最新最终分钟由 API 选择。
合约输入复用详情页 resolveMarket 的搜索规范，支持 BLUR 或完整合约代码。
“运行规则”只读快照；榜单的所有窗口（含 72h）链接到同一截面时点，
不再创建旧阶段分析任务。旧后端端点、案例和机会仍保留。

页面为 Signal Terminal，无 antd、CandleChart、阶段分析或保存案例。
桌面按设计显示四象限与 1h 对照、背离/拥挤卡、420px 上下文右栏。
≤768px 单列，顺序为规则→AI→走势，44px 输入/按钮，存档徽标移到标题下。
NULL 保持 —；ZERO 显示“无成交”，不冒充有效数值；有效数值零不着涨跌色。
背离卡根据价格符号只展示相关分支；小时 NULL 点截断曲线，不跨缺口连线。

AI 配置状态复用现有状态接口，未配置时保留规则并隐藏最近分析。
页面打开绝不自动 POST；点击“生成 AI 解读”才提交当前展示的最终分钟。
3 秒 GET 轮询 pending/running；完成后停轮询。失败可重试，完成后按需读取模型输入。
规则读取和解读错误分别展示，不互相遮挡；不同 URL 隔离解读状态。

PROMPT_VERSION 现为 v2（上文 v1 为第一步实现记录）。不迁移或改写 v1 存档。
新请求的唯一键使用 v2，因此相同快照也会生成独立 v2 存档。
`explain_view.model_view` 将规则百分比/比率格式化为带符号两位小数，
美元紧凑格式；条件提供 label/value_display/status/op_display/threshold_display/ok，
附 1h 分类、触发含义、小时序列摘要和仅非有效的质量计数/分钟。
ZERO、OBSERVED、NONE_OBSERVED 均不列为缺口。
存档 input 恰为发给模型的该视图（不再是原始快照），fingerprint 仍为原快照指纹。
所有模型温度 0，简体中文，只使用显示精度，解释触发含义、简述未触发，无交易建议。

测试代码：`test_analysis_explain_view.py` 覆盖 BLUR 精度/含义、有效零与无清算、
v1/v2 键隔离和实际存档/传给 provider 的输入一致；既有生命周期测试同步版本。
`FeatureAnalysis.test.tsx` 覆盖规则/象限/缺失、URL、409、AI 配置/轮询/缓存/重试/
输入展开、走势图缺口与手机 CSS 约束；榜单测试改验 URL 和零旧任务调用。
CI 截图新增 BLUR completed 与 AZTEC insufficient，分别在 1440/390 截图并检查溢出。
截图与单测共用 `frontend/e2e/fixtures/analysis-*.json`；走势数组来自设计生成器，
规则条件来自任务书 BLUR/AZTEC 生产示例，文本为固定测试夹具，不调用真实模型。
本机未运行测试、构建、npm、Docker、截图、生产查询或任何 AI 调用。
部署为 API＋frontend；无迁移，不重启 collector。


### 截图审查修正（部署前）

分析页标题由 Shell 提供，页内只保留副标题。主操作采用
`.an-page .sg-button.an-primary`，优先级高于通用 `.sg-button` 及其 hover，
不依赖懒加载 CSS 的先后顺序；已配置且有快照时按钮不禁用。
阈值列固定 92px、nowrap；绝对带阈值无符号，整值不显示小数。
CI 截图增加按钮 enabled、背景/文字/字重及单标题断言。

AZTEC 夹具使用净主动额 $8,115.243、成交额 $369,110.999，比例 +2.20%，
1h 价格 +0.6641%、OI +0.0431%；持仓 1 分钟 STALE，大户多空比 3 分钟 STALE
（08:10、08:15、08:20 UTC）。未提供真实逐小时序列，小时值使用 NULL，
不再复用 BLUR 或凭窗口总量编造小时分布；演示解读同步此质量与数据。
已只读对照 run 44501395153 的 390 截图：quality-expanded 与 analysis 同样
出现 sticky Shell 页头处于长图中段的现象，未修改共享 Shell。
本轮仍未运行测试、构建、npm、Docker 或截图。

### DeepSeek JSON mode 修正（提示词 v3）

生产观测：2026-11-19 10:30，BLUR 07:45 v2 输入、deepseek-v4-pro、thinking
关闭且温度 0 时，function_calling 有时没有工具调用，导致结构化结果为 None。
DeepSeek 解读改用 json_mode，并追加明确的单 JSON 对象格式说明；模板中的
字面花括号使用双写转义。旧阶段分析仍为 function_calling，OpenAI/Claude
解读的原有 prompt 与结构化调用方式不变。PROMPT_VERSION=v3，v2 存档不改写。

None 或 Explanation 验证失败（含结构化解析器报错）时，原输入再调用一次；
最多两次，仍共享原有总超时预算、semaphore 与 owner/lease 围栏。
网络/服务错误不增加此层重试。日志仅输出固定文案和尝试次数，不输出解析异常、
模型正文或密钥；两次失败仍仅存通用错误。
测试代码覆盖 JSON mode、字面花括号、两种其他提供商路径、旧分析默认方法、
None/无效字典/验证异常/解析异常的一次重试和两次失败、同输入与脱敏、v2/v3 键隔离。
本机未运行测试、构建、npm、Docker 或提供商调用；部署仅 API，无迁移。
