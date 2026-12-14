# REST book 独立写通道

> 以下为独立写通道的原交付记录。文中 CI 和部署状态对应当时的记录。

代码基线 c9db9d4；本修复尚未部署。本机不运行测试/构建/npm/Docker，未访问生产或 OKX。

## 阻塞机制与方案

已按 main 源码核对：原 attempt 在 MAX_IN_FLIGHT（每阶段 16）内等待
publish_rest_book；后者先等待与成交共享的 slots，再等待共享数据库队列准入。
因此 HTTP 已完成仍占请求槽，成交积压会把尚未发出的冷合约挤出 24 秒窗口。
已基于该代码路径确认：新增 burst 回放的 `not_reached == 0` 断言在 main 将失败；
这里是源码推导，不是执行了 main 测试。回放和修复验证均留给 CI。

采用最直接的独立通道，无数据库 schema/迁移改动：

- CryptofeedWrapper.book_slots：固定 578（2×289）个槽，持有至提交及 latest 发布完成。
- TimescaleClient.book_queue：独立 578 容量；只通过 submit_book 接收 REST book。
- 独立 db-book-writer 复用现有 insert_batch 的事务、幂等、重试与失效标记代码，
  使用现有数据库 pool；既不排在成交 FIFO 后面，也不等待成交 worker 的批次结束。
- 原 slots/queue/db-writer、成交去重/持久化/TCP 背压完全保留；WS book 继续 submit。
- 主进程监视两个 worker，任一个失败都会启动原有停机路径；close 排空两个队列，
  即使一侧失败也先等待另一侧结束，再关闭 pool 并抛出失败。

HTTP 得到有效事件后，只创建由 sampler 持有的准入任务，立即释放 inflight。
没有修改 pacer、限额、hot/cold/full、hedge 启用默认值或 dispatcher 的逐次启动代码，
没有添加每次启动的 await、handoff wait 或 joiner。仍只由 race 胜者提交一行。

质量检查可产生 QualityLog 并等待共享队列；因此 REST book 的该检查移到提交和
latest 之后，且先释放专用槽位。检查仍被 wrapper.writes 持有并在关闭时排空，
失败仍置 wrapper.failure，但不再成为 book 准入的隐藏共享队列依赖。
检查使用原始 source/receipt，事件模型验证仍在抓取路径完成；WS 检查路径不变。

## 时限、记账与诊断

C+5 只取消 HTTP 工作，既不取消准入任务，也不取消已入队 durability future。
wrapper.close 在来源停止后先 sampler.close 排空准入，再等待持久化/Redis/质量检查。
没有为了写入再增加一次临近 close 的等待，不等待提交才启动下一条请求。

`rows`/`rows_before_close` 在 publish 成功返回（已交给 writer 且准入）后递增一次，
并非“已提交”计数；提交失败由现有 write_failures 诊断与 wrapper.failure 报告。
时间仍为 C−1µs，source>C 的 after_close 和所有验证/重试规则不变。
同一 sweep 的 depth_sources、未覆盖集合在迟到准入成功后更新；旧 sweep 不覆盖新
sweep 的覆盖状态。hedge 的 rows_saved 也只在已准入后结算一次。

`sweep.status().fetched_write_pending` 是最近 sweep 已抓取但仍待准入的数量；
`write_admissions_pending` 包含所有尚未完成的准入任务。原 diagnostics.pending_writes
继续包含准入/提交阶段的观测。book_sweep_incomplete 增加 write_pending 字段，
missing 包含这些行，但 failures 不把“尚在等待”当成失败；迟到准入失败再补记一次。
not_reached 仍只指没有实际请求的 symbol；HTTP deadline 不包含待准入的行。

578 槽位不是无限持久化能力：若 book 自身的 DB/Redis 长时间不恢复，会保留待准入
任务并显式报告，绝不静默丢行。共享数据库资源/行锁仍可能延迟提交；本修复隔离的是
成交槽位、队列和批次准入，未承诺数据库故障时的提交 SLA。
迟提交继续由既有 6 分钟 final delay / 5 分钟 late-commit recompute 规则处理。

## 测试代码（本机未执行）

`tests/test_book_write_lane.py`：

1. 289 合约、真实 15/s pacer、0.3–0.6s 假 HTTP。成交持有全部共享槽位 23 秒，
   C+6 才提交。旧 inline publish 对照 not_reached>0；修复路径 289 行全部发起、
   准入并最终提交，不因 C+5 丢失已准入写入。
2. 相同忙循环短停顿下，与原 inline dispatcher 对照启动次序和时间，确认不串行化。
3. sweep 返回时准入仍阻塞：rows 为 0、pending 为 2、failures/not_reached 为 0；
   解除阻塞后 rows/rows_before_close/depth_sources 正确且不重复。
4. 迟到准入失败只计一次并置 wrapper.failure；提交失败不发布 latest。
5. 真实 TimescaleClient 的两个 asyncio worker、假 insert_batch：成交 worker、
   共享队列、共享 callback slots 全满时 book 仍独立准入并提交。
6. 质量告警阻塞时，book latest 已在提交后发布，578 个专用槽位已经释放。
7. mock pool connect/close 检查两个 worker 生命周期和双侧排空，不连数据库。
8. 一个 HTTP 一直不返回，实际触发 C+5 超时；另一已准入行在 C+6 提交并发布 latest，
   durability future 未被取消。

旧 after_close/模型验证/hedge/pacer/WS 测试保留；REST writer/诊断测试的 mock
改为 submit_book/book_slots，仍验证持久化先于 latest，Redis 时间不进入 commit 指标。
旧机制回放只把当前源码的交接替换为 inline await，不在 CI 用 git show 读取历史对象。
现有 book 集成测试代码在检查已写入行之前显式 sampler.close，等待独立准入任务完成；
这是适配新准入生命周期，不改变原有 DB 断言，本机未运行该集成测试。

部署需 collector 重启，只能在美盘以外（避开 UTC 13:30–21:00），由用户批准安排。
本次只提交代码，不执行部署或重启。
