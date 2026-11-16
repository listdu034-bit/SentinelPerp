# GitHub Actions 表达式上下文逐项核对

依据 [GitHub 官方 Context availability 表](https://docs.github.com/en/actions/reference/workflows-and-actions/contexts#context-availability)。
下面列出工作流中全部显式表达式，以及 if 的隐式表达式。按所在 YAML key 检查上下文，
并核对 always/cancelled 等位置受限函数；toJSON 是普通表达式函数。
本核对属于本机 YAML 解析，不是 actionlint、GitHub 服务端验证或工作流运行。

| 位置类别 | 本文件实际使用的上下文 | 结论 |
|---|---|---|
| workflow env | inputs、vars | 允许；不引用 env/runner |
| concurrency | github | 允许 |
| job env（三个 job） | github | 允许；不再引用 runner |
| job outputs | steps + toJSON | 允许 |
| job if | github + always | 允许 |
| step if | steps + always/cancelled | 允许 |
| step with | github、env | 允许 |
| step env | needs、steps、github + toJSON | 允许 |

## 临时目录隔离

- frontend.CI_PLAYWRIGHT_DIR = github.workspace/.ci-tmp/heavy-tests-browser。
- publish-results.CI_RESULTS_INCOMING = github.workspace/.ci-tmp/ci-incoming。
- publish-results.CI_RESULTS_PAYLOAD = github.workspace/.ci-tmp/ci-results-payload。
- 根 .gitignore 的 /.ci-tmp/ 与 Ruff 的 extend-exclude 同时排除该目录。
- Vitest 仍从 frontend/ 运行，配置未覆盖 root，仓库根的 .ci-tmp 是其兄弟目录，
  不在测试扫描根内；浏览器工具安装也晚于 vitest。没有更改 Vitest 的默认 exclude，
  避免覆盖默认 node_modules 排除。
- 两个 artifact 上传仅选择 ci-artifacts 和 frontend/dist，并额外明确排除 .ci-tmp/**。
- collect_results 仅遍历 incoming 中各 job 的 artifact 根，payload 是其兄弟目录；
  相对路径任一层出现 .ci-tmp 都会被 EXCLUDED 拦截。正常 incoming 的绝对祖先名称
  不参与相对路径过滤，因此不会误拒绝所有结果。
- publish-results.sh 中的 $RUNNER_TEMP 是 runner 启动后的 shell 环境变量，
  不属于 job env 的 GitHub 表达式，保留用于独立 git 临时仓库。

## 全部表达式

| YAML 位置（step 使用 id） | 类别 | 表达式 | 使用上下文 | 函数 | 核对 |
|---|---|---|---|---|---|
| `concurrency.group` | concurrency | `github.ref` | github | 无 | 通过 |
| `env.BASE_REF` | workflow env | `inputs.BASE_REF &#124;&#124; vars.BASE_REF &#124;&#124; 'e8c36c3'` | inputs,vars | 无 | 通过 |
| `jobs.backend.if` | job if | `github.ref != 'refs/heads/main'` | github | 无 | 通过 |
| `jobs.backend.outputs.steps_json` | job outputs | `toJSON(steps)` | steps | toJSON | 通过 |
| `jobs.backend.env.CI_DB_CONTAINER` | job env | `github.run_id` | github | 无 | 通过 |
| `jobs.backend.env.CI_DB_CONTAINER` | job env | `github.run_attempt` | github | 无 | 通过 |
| `jobs.backend.env.CI_REDIS_CONTAINER` | job env | `github.run_id` | github | 无 | 通过 |
| `jobs.backend.env.CI_REDIS_CONTAINER` | job env | `github.run_attempt` | github | 无 | 通过 |
| `jobs.backend.env.CI_DB_IMAGE` | job env | `github.run_id` | github | 无 | 通过 |
| `jobs.backend.env.CI_DB_IMAGE` | job env | `github.run_attempt` | github | 无 | 通过 |
| `jobs.backend.env.CI_ARTIFACTS` | job env | `github.workspace` | github | 无 | 通过 |
| `jobs.backend.steps.prepare.if` | step if | `!cancelled() && steps.checkout.outcome == 'success' && steps.python.outcome == 'success'` | steps | cancelled | 通过 |
| `jobs.backend.steps.select.if` | step if | `!cancelled() && steps.prepare.outcome == 'success'` | steps | cancelled | 通过 |
| `jobs.backend.steps.dependencies.if` | step if | `!cancelled() && steps.prepare.outcome == 'success'` | steps | cancelled | 通过 |
| `jobs.backend.steps.start.if` | step if | `!cancelled() && steps.prepare.outcome == 'success'` | steps | cancelled | 通过 |
| `jobs.backend.steps.initialize.if` | step if | `!cancelled() && steps.start.outcome == 'success'` | steps | cancelled | 通过 |
| `jobs.backend.steps.full.if` | step if | `!cancelled() && steps.initialize.outcome == 'success' && steps.dependencies.outcome == 'success' && steps.select.outcome == 'success'` | steps | cancelled | 通过 |
| `jobs.backend.steps.heavy.if` | step if | `!cancelled() && steps.initialize.outcome == 'success' && steps.dependencies.outcome == 'success' && steps.select.outcome == 'success'` | steps | cancelled | 通过 |
| `jobs.backend.steps.migrations.if` | step if | `!cancelled() && steps.initialize.outcome == 'success'` | steps | cancelled | 通过 |
| `jobs.backend.steps.ruff_check.if` | step if | `!cancelled() && steps.dependencies.outcome == 'success'` | steps | cancelled | 通过 |
| `jobs.backend.steps.ruff_format.if` | step if | `!cancelled() && steps.dependencies.outcome == 'success'` | steps | cancelled | 通过 |
| `jobs.backend.steps.diff.if` | step if | `!cancelled() && steps.checkout.outcome == 'success'` | steps | cancelled | 通过 |
| `jobs.backend.steps.cleanup.if` | step if | `always() && steps.checkout.outcome == 'success'` | steps | always | 通过 |
| `jobs.backend.steps.summary.if` | step if | `always() && steps.checkout.outcome == 'success' && steps.python.outcome == 'success'` | steps | always | 通过 |
| `jobs.backend.steps.upload.if` | step if | `always()` | 无 | always | 通过 |
| `jobs.backend.steps.upload.with.name` | step with | `github.run_id` | github | 无 | 通过 |
| `jobs.backend.steps.upload.with.name` | step with | `github.run_attempt` | github | 无 | 通过 |
| `jobs.frontend.if` | job if | `github.ref != 'refs/heads/main'` | github | 无 | 通过 |
| `jobs.frontend.outputs.steps_json` | job outputs | `toJSON(steps)` | steps | toJSON | 通过 |
| `jobs.frontend.env.CI_ARTIFACTS` | job env | `github.workspace` | github | 无 | 通过 |
| `jobs.frontend.env.CI_PLAYWRIGHT_DIR` | job env | `github.workspace` | github | 无 | 通过 |
| `jobs.frontend.steps.dependencies.if` | step if | `!cancelled() && steps.checkout.outcome == 'success' && steps.node.outcome == 'success'` | steps | cancelled | 通过 |
| `jobs.frontend.steps.vitest.if` | step if | `!cancelled() && steps.dependencies.outcome == 'success'` | steps | cancelled | 通过 |
| `jobs.frontend.steps.build.if` | step if | `!cancelled() && steps.dependencies.outcome == 'success'` | steps | cancelled | 通过 |
| `jobs.frontend.steps.browser.if` | step if | `!cancelled() && steps.dependencies.outcome == 'success'` | steps | cancelled | 通过 |
| `jobs.frontend.steps.screenshots.if` | step if | `!cancelled() && steps.build.outcome == 'success' && steps.browser.outcome == 'success'` | steps | cancelled | 通过 |
| `jobs.frontend.steps.summary.if` | step if | `always() && steps.checkout.outcome == 'success' && steps.python.outcome == 'success'` | steps | always | 通过 |
| `jobs.frontend.steps.upload.if` | step if | `always()` | 无 | always | 通过 |
| `jobs.frontend.steps.upload.with.name` | step with | `github.run_id` | github | 无 | 通过 |
| `jobs.frontend.steps.upload.with.name` | step with | `github.run_attempt` | github | 无 | 通过 |
| `jobs.publish-results.if` | job if | `always() && github.ref != 'refs/heads/main'` | github | always | 通过 |
| `jobs.publish-results.env.CI_RESULTS_INCOMING` | job env | `github.workspace` | github | 无 | 通过 |
| `jobs.publish-results.env.CI_RESULTS_PAYLOAD` | job env | `github.workspace` | github | 无 | 通过 |
| `jobs.publish-results.steps.python.if` | step if | `always() && steps.checkout.outcome == 'success'` | steps | always | 通过 |
| `jobs.publish-results.steps.backend_artifact.if` | step if | `always() && steps.checkout.outcome == 'success'` | steps | always | 通过 |
| `jobs.publish-results.steps.backend_artifact.with.name` | step with | `github.run_id` | github | 无 | 通过 |
| `jobs.publish-results.steps.backend_artifact.with.name` | step with | `github.run_attempt` | github | 无 | 通过 |
| `jobs.publish-results.steps.backend_artifact.with.path` | step with | `env.CI_RESULTS_INCOMING` | env | 无 | 通过 |
| `jobs.publish-results.steps.frontend_artifact.if` | step if | `always() && steps.checkout.outcome == 'success'` | steps | always | 通过 |
| `jobs.publish-results.steps.frontend_artifact.with.name` | step with | `github.run_id` | github | 无 | 通过 |
| `jobs.publish-results.steps.frontend_artifact.with.name` | step with | `github.run_attempt` | github | 无 | 通过 |
| `jobs.publish-results.steps.frontend_artifact.with.path` | step with | `env.CI_RESULTS_INCOMING` | env | 无 | 通过 |
| `jobs.publish-results.steps.bundle.if` | step if | `always() && steps.checkout.outcome == 'success' && steps.python.outcome == 'success'` | steps | always | 通过 |
| `jobs.publish-results.steps.bundle.env.CI_NEEDS_JSON` | step env | `toJSON(needs)` | needs | toJSON | 通过 |
| `jobs.publish-results.steps.bundle.env.CI_DOWNLOAD_STEPS_JSON` | step env | `toJSON(steps)` | steps | toJSON | 通过 |
| `jobs.publish-results.steps.publish.if` | step if | `always() && steps.bundle.outcome == 'success'` | steps | always | 通过 |
| `jobs.publish-results.steps.publish.env.GITHUB_TOKEN` | step env | `github.token` | github | 无 | 通过 |

共核对 58 个表达式，未发现其他越界上下文。YAML 解析通过不等于 GitHub 服务端完整校验通过。

新增 jobs.backend.steps.old_api.if 使用 steps.prepare.outcome 与 cancelled()，
属于 step if 允许范围；三个 runs-on 均为无表达式的 ubuntu-24.04 字面值。
