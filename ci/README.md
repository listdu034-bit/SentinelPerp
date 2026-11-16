# Heavy tests CI：审查说明

仅写工作流、辅助脚本和浏览器夹具。基于 `e8c36c3`，独立 worktree
`ci-heavy-tests` / 分支 `ci/heavy-tests`；未提交、未推送、未改 app/backend 代码。
本机不运行 Docker、pytest、vitest、构建、npm/pip 安装或任何新辅助程序。
只允许 YAML 解析、`bash -n` 和 `git diff --check`。

## 文件与执行边界

- `.github/workflows/heavy-tests.yml`：feat/**、fix/**、ci/** push，手动 dispatch；
  main 被两个 job 的条件排除；按 ref 互斥并取消旧任务。默认 token 仅 contents:read。
- `ci/backend.sh`：独立 docker run DB/Redis、就绪检查、双测试库初始化、lint diff、
  全量/附加重测、新增迁移往返、always 清理；没有全局 prune 或生产容器名。
- `ci/environment.py`：源码环境变量审计，写明每个读取位置，未知 TEST_* 明确失败。
- `ci/heavy_selection.py`：仅从源码检测候选文件/函数，不 import/collect 来探测。
- `ci/pytest_artifacts.py`：仅 CI pytest 加载。EXPLAIN 返回时立即落盘，刷新 SQL
  记录 UTC/耗时；断言失败时仅保存白名单测量局部量，解决先失败后未写 report 的问题。
- `ci/junit_summary.py`：JUnit 计数，逐个列出 skip 名称/理由；backend 任一 skip 失败。
- `ci/screenshots.mjs`：Chromium、vite preview、API/WS mock、三个宽度及截图 manifest。
- `ci/__init__.py`：辅助插件模块命名空间。
- `frontend/e2e/fixtures/{profile,rolling,minutes,candles}.json`：静态认证/WS/状态、
  12 合约全窗口、8 分钟状态、1m/5m/1h/1d K 线。包含 VALID、ZERO、INCOMPLETE、
  NONE_OBSERVED、STALE、MISSING、PARTIAL、INVALID、UNKNOWN、UNCOVERED 和非 final。

所有资源仅由 GitHub hosted runner 创建。DB build 使用现有 Dockerfile：
TimescaleDB 2.17.2-pg15 + pgvector 0.8.0；DB 限 2 CPU/3GiB，Redis 1 CPU/256MiB。
DB、卷、Redis 名含 run_id/attempt；端口仅 loopback；Redis save/appendonly 关闭，
/data 为 tmpfs。Redis/DB 凭证都是临时字面值。cleanup always 收集日志并精确删除
本 job 容器及卷，不运行 collector/API，不连接 OKX。

## 环境变量逐项来源

以 `rg -n 'os\.(getenv|environ)' tests` 搜索四个待审 worktree 的源码；也查看嵌入的
probe 子进程字符串。CI 中 environment.py 再扫描实际 checkout，产物为
`environment-reads.json`；不把当前工作区未提交文件误当成已经上 CI 的提交。

| 变量 | 来源与处理 |
|---|---|
| TEST_DATABASE_URL | test_integration.py:23、test_api_integration.py:28 及各 migration/integration 文件；专用 ci_test 库 |
| TEST_REDIS_URL | test_integration.py:24/94、test_api_integration.py:29、test_m2_integration.py:342；专用 Redis 的 DB 15 |
| TEST_M2_DATABASE_URL | test_m2_integration.py:24、test_cross_section_integration.py:26、test_rolling_features_integration.py:14、funding/OI integration；专用 ci_m2 库。这是已发现的完整 TEST_M* 家族 |
| CROSS_SECTION_REPORT | test_cross_section_integration.py，基线:196、第二步待审文件:279；full/heavy 各自 reports/cross-section.json |
| CROSS_SECTION_STATUS_REPORT | 第二步待审 test_cross_section_status_integration.py:145；full/heavy 各自 reports/cross-section-status/ |
| BOOK_DB_REPORT | test_book_rest_integration.py:240；reports/book-db.json |
| OBI_MIGRATION_REPORT | test_obi_10bps_migration.py:189；reports/obi-migration.json |
| BASIS_MIGRATION_REPORT | test_basis_migration.py:180；reports/basis-migration.json |
| LS_FEATURE_REPORT | test_long_short_features_integration.py:202；reports/long-short-feature.json |
| FUNDING_TIMING_REPORT | test_funding_percentile_7d_integration.py:187；reports/funding-timing.json |
| BOOK_HEDGE_TEST_REVISION | test_book_hedge_busy.py:119；空字符串，选当前 checkout，不做旧版本比较 |
| BOOK_PACER_TEST_REVISION | test_book_pacer_drift.py:18；同上 |
| PROBE_MODE、PROBE_DSN | test_obi_10bps_migration.py:245/255，测试在:272 起创建自己的私有库并传递 old/new；suite 清除全局值，不覆盖子进程私有值 |
| DATABASE_URL、REDIS_URL | Settings 的默认连接路径也显式指向 runner 测试服务；不会读取生产 .env |
| CONSOLE_TEST_URL / USERNAME / PASSWORD | frontend/src/live.integration.test.tsx:21–24；这是另一个 nginx/真实 API 的 opt-in 集成套件，本任务 frontend job 没有运行该服务，保持未设置并在 vitest summary 中列出 3 个既有 skip；backend 不允许 skip |

报告路径统一在 ci-artifacts/，full/heavy 分目录，避免互相覆盖。既有测试硬编码写入
`data/` 的结果另复制到相应 legacy-data/。部分旧测量 JSON 内资源字段写死为
0.25 CPU/512MiB，不能当成本 CI 参数；以本次 resources.txt 和 job 设置为准。
本任务没有改动测试本身来修正这些旧报告字段。

## 四个待审分支的源码检测（非测试执行结果）

所有分支目前 HEAD 都是 e8c36c3；下表额外检查各自独立 worktree 的未提交文件。
合并或 cherry-pick 本 CI 后，运行时只以实际 checkout 文件为准。

| 分支 | 额外 heavy step 将检测到的测试 | 新迁移往返 |
|---|---|---|
| feat/cross-section-2 | test_cross_section_integration.py::test_289_symbols_72h_plans_latency_and_default_time（待审实现 289×4802）；test_cross_section_status_integration.py（等价/修订/水位线契约） | migrate_feature_status_1h.sql + backfill_feature_status_1h.sql + rollback_feature_status_1h.sql |
| fix/cvd-invalidation | 继承基线 289×4322 测量；新增 test_cvd_invalidation_integration.py（跨日/并发、600 后续分钟、代际围栏、迁移回退） | migrate_cvd_invalidation.sql + rollback_cvd_invalidation.sql，无 backfill |
| feat/screener-long-sums | 继承基线 289×4322 测量；CVD/status 模块不存在，记录 not applicable | 无新增 SQL |
| feat/market-detail | 同上；还会截图已有市场详情路由 | 无新增 SQL |

ci/heavy-tests 本身也是基线 289×4322；没有把第二步/CVD 未提交改动复制进来。
heavy 选择在 full 之前只计算一次。full 用 --deselect 排除这些函数（含参数化实例），
heavy 只运行同一清单，不再重复跑；二者分别产出 JUnit，最终统一汇总。
新增迁移以 BASE_REF（输入/仓库变量，默认 e8c36c3）的 merge-base 为比较基准；
每个新增 migrate 必须有 rollback，单独 fresh DB 执行 migrate → SQL backfill（若有）
→ rollback → migrate，并记录 UTC 和毫秒。init 的镜像可能已定义对象，第一次检查
幂等性，rollback 后检查实际重建。未擅自猜测未来 Python/shell backfill 的 CLI：
遇到该类新 backfill 明确失败，要求增加经过审查的 adapter。

## 截图隔离与已知兼容点

- 固定 UTC 时间 2026-11-09T12:00:00Z、Asia/Shanghai、zh-CN、暗色、单倍像素、
  浏览器 Date 固定但不冻结定时器。宽 1440 / 1024 / 390，全页面截图。
- sessionStorage 使用假会话，/users/me 也 mock；API 未匹配路径返回 501 并导致脚本
  失败，不会用空数据掩盖缺夹具；外网请求阻断。WS 不 connectToServer，直接回固定快照。
- e8c36c3 的 `/` 实际 Navigate 到 `/status`。脚本先访问 `/`，若未显示市场截面则
  导航 `/screener`；manifest 记录 requested/actual，保留 app 源码。未来 `/` 若直接
  显示市场截面则保留 `/`。市场详情仅在 App 路由存在时截图。
- 浏览器工具固定 playwright@1.56.1，安装在 runner 临时目录，不改 frontend 锁文件；
  Chromium 和系统依赖也仅由 runner 安装。前端 npm ci 仍只使用项目锁文件。

## 尚未验证的风险

本机禁止运行程序，尚无 CI 测试、容器启动、构建或截图成功的证据。首次推送/运行须由
用户审查后安排；本任务不提交、不推送。实际 Actions 上仍需核对依赖解析、runner
镜像/网络可用性、完整 suite 用时、重测开销及截图效果。后端缺 env、任一 skip、
断言失败、迁移失败都会失败；不会为过关删除断言或静默忽略失败。历史 commit 引用
（例如 558b79a、ef59268）由 fetch-depth:0 提供，若不在仓库完整历史中会明确失败。

## 本机允许的检查

已通过 YAML 解析、`bash -n ci/backend.sh`；`git diff --check` 同时对所有新增文件
逐项使用 `--no-index --check /dev/null <file>` 检查。no-index 对新文件内容差异可能
返回 1，但只有非空诊断或更高错误码才算检查失败。未运行 Python/JS 编译或 lint，
也没有启动任何工作流步骤；这些运行结果须等待审查后在 hosted runner 验证。

## 审查修正：一次运行、独立收集、Git 结果回传

- `select` 在 full 之前保存 heavy-selection.json 与 heavy-selectors.txt。full 对每个
  selector 使用 --deselect；heavy 不再探测，直接读取清单。无 heavy 用例时明确标记
  not applicable，写 tests=0 / skipped=0 的 JUnit，不伪造通过的用例。
- 测试与迁移依据 start/initialize/dependencies/select 的 outcome 运行，包含
  !cancelled() 条件；full 失败不挡 heavy/迁移。三个 lint 放最后且相互独立。
  frontend build 只依赖 npm ci，截图只依赖 build/browser，均不依赖 vitest 成功。
  没有 continue-on-error，任一步失败仍使所属 job 失败。取消时不再启动依赖服务的工作；
  清理、汇总和上传仍用 always()。
- 两个工作 job 在结束时通过 outputs.steps_json 导出完整 step outcome/conclusion，
  包括 upload 结果；不是上传前的未完成快照。JUnit summary 同时持久化到 summary.md。
- 新增 `publish-results`（needs backend/frontend，always，main 除外）。只有此 job
  拥有 contents:write；其余继承 contents:read。用 download-artifact@v4 下载两份
  artifact，某份缺失也继续整理另一份及 needs 状态，记录缺失但不掩盖下载失败。
- `ci/collect_results.py` 整理 summary、JUnit、timings、reports、EXPLAIN、环境审计、
  PNG 与 status.json。status 包含源码 commit SHA、ref、run id/attempt、两个 job
  的最终 result、每步 outcome/conclusion，以及下载 outcome；取消造成缺字段时标记
  unavailable。采集 job 自身的 publish 结果由 Actions 记录，避免提交自引用状态。
- 排除任何 dist/node_modules/.git/__pycache__；只收集 md/txt/xml/json/jsonl/log/png。
  .log/.jsonl 超过 2MiB 只保留末尾（JSONL 去除首个不完整行），manifest 记录原大小、
  保存大小和 tail_only。frontend/dist 仍可留在原 artifact，但不会进入 ci-results。
- `ci/publish-results.sh` 仅在 hosted Actions 运行。使用默认 GITHUB_TOKEN，通过 git
  环境配置认证，checkout 不持久化凭据。首次创建无应用历史的孤儿分支 ci-results，
  保存 `<完整分支名>/<run_id>-<attempt>/`。已有结果采用追加提交，不 force push。
  首次 push 冲突后最多三次 fetch+rebase；并发首次建分支则 --onto + --root 合并根。
- ci-results 不匹配 feat/**、fix/**、ci/**，push 不会触发本工作流。用户仅凭原有 Git
  部署密钥即可 fetch ci-results 读结果，不需要获取 artifact 的 API token。

本轮新增辅助文件：ci/collect_results.py、ci/publish-results.sh。
其余修改：工作流、backend.sh、heavy_selection.py、junit_summary.py、本说明。
未在本机模拟 Git 推送、rebase、artifact 下载或执行任何辅助程序；这些仍需 runner
验证。仓库/组织若禁止 GITHUB_TOKEN 写 contents 或限制 ci-results 分支，结果发布会
明确失败，不能用本机密钥或额外 API token 绕过。

## 工作流上下文修正

三个 job env 的 runner.temp 改为 github.workspace 下的 .ci-tmp/ 原目录名。
完整逐表达式核对及隔离说明见 [CONTEXT_AUDIT.md](CONTEXT_AUDIT.md)。
.gitignore 与 Ruff 显式忽略 .ci-tmp，artifact 上传明确排除，结果收集也禁止该目录。
Vitest 工作目录仍为 frontend，.ci-tmp 位于它之外，且浏览器安装发生于 vitest 之后。

## 第一轮 CI 公共修正

三个 job 固定 ubuntu-24.04，避免 ubuntu-latest 漂移到 Playwright 1.56.1 不支持的
26.04。environment.py 的输出表达式按 CI 提供的 Ruff 格式差异拆回多行。

新增 ci/build-old-api.sh：在当前分支历史中查找首次加入
scripts/migrate_long_short_features.sql 的提交，取其第一父提交，git archive 到
runner 临时目录，再用该提交的 docker/api.Dockerfile 构建兼容验证镜像。
LS_OLD_API_IMAGE 与 LS_OLD_API_SOURCE_COMMIT 由 GITHUB_ENV 传给后续测试；
ls-old-api-provenance.json 同时记录镜像、源码提交和迁移引入提交。
已有历史核对为迁移 d93a8da、其父提交 5512582；脚本按历史查找，不硬编码这些 SHA。
测试删除主机特有镜像 ID，缺少 LS_OLD_API_IMAGE 时明确失败，不 skip；测量报告中的
api_image 使用实际镜像名，并记录 api_image_source_commit。镜像构建失败不阻断其余
可执行测试，相关兼容验证会给出缺少镜像变量的明确失败。
本机仅写入并提交这些代码，没有构建镜像、运行测试或推送。

## 第二轮截图修正与证据

源码核对见 [SCREENSHOT_AUDIT.md](SCREENSHOT_AUDIT.md)。各宽度独立 try/finally，
失败保存 failure-<width>.png / .html / .json（console、pageerror、unexpected、
请求/响应、最后 URL 和会话是否存在），继续尝试其他宽度后以失败退出。
collect_results 允许 .html，让仅使用 Git 的用户也能拿到 DOM 证据。
认证夹具 expiry 改为固定时钟后一小时；直接访问源码中的 /screener，并等待认证响应、
页面容器和 BTC 行就绪。CI 构建显式固定 V1/M2/WS 基础地址，不修改产品代码。
