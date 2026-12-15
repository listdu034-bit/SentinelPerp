# 状态盲特征聚合退役

本分支提供迁移，尚待 CI 验证与用户批准生产 DROP。部署仅运行迁移；无应用
行为改动，无 API/collector 重启，无 OKX 请求。此文的生产证据来自任务书，
本次没有访问生产，也没有在本机运行测试、构建、npm 或 Docker。

## 依据（任务书提供的生产观测，2026-11-18 约 06:20 UTC）

代码检索 backend、frontend/src、ci、scripts 后，三个旧聚合无业务读取方，
仅由旧 migrate_m2.sql 创建，并由历史兼容测试验证。它们不检查来源状态、不
记录有效分钟数，将缺失/无效分钟与有效值混合，不能作为可靠特征归档。
11-11 至 11-18 的状态感知小时统计中，42,212 个桶有 1,157 个不足 60 分钟
（2.7%）、4,627 个含非有效成交分钟（11%）。旧小时视图无法表达这些差异。

| 旧视图 | 任务书容量 | 刷新成本 |
|---|---|---|
| market_features_5m | 362 MB，约 21 MB/天，约 7.7 GB/年 | 每 5 分钟，约 0.8 秒 |
| market_features_1h | 26 MB | 每小时 |
| market_features_1d | 1.3 MB | 每天，约 7.7 秒 |

三者均无 retention policy，5m 无限增长；主机剩余磁盘 44 GB。这些数字不是
本次复测。任务书确认旧聚合全部历史仍在保留 60 天的分钟表内，因此现在可
重建；将来超出分钟保留范围的历史不能承诺可恢复。

## 2026-11-18 退役时的保留约定

- market_features_1m 保留 60 天。
- 唯一特征聚合是截面使用的状态感知 market_features_status_1h，无 retention
  policy；其成交/清算有效分钟计数与有效行部分和，不是完整的长期特征归档。
- 退役时尚无超过 60 天的特征归档。后续归档设计要求包含各来源的有效分钟计数，
  且仅对有效行计算数值，保留 ZERO、NULL、STALE、INVALID 的区别。
- candles_*、*_daily、*_hourly 的 P0 汇总及保留策略均不变。

当前 `market_features_1m` 保留 180 天（见 `scripts/migrate_feature_retention_180d.sql`），永久小时归档由 `feature_hourly` 提供。参见 [数据架构](DATA_ARCHITECTURE.md)。

## 历史部署与核验记录

用已批准的数据库连接启动 psql，ON_ERROR_STOP 开启。先记录旧视图对应的
物化表和刷新任务 ID；不要依赖删除后的物化表名反查已消失的策略。
下面代码在同一 psql 会话中执行，不使用 --single-transaction：

```sql
\set ON_ERROR_STOP on
SELECT ca.view_name,ca.materialization_hypertable_name,j.job_id
FROM timescaledb_information.continuous_aggregates ca
LEFT JOIN timescaledb_information.jobs j
  ON j.hypertable_schema=ca.materialization_hypertable_schema
 AND j.hypertable_name=ca.materialization_hypertable_name
WHERE ca.view_schema='public'
  AND ca.view_name IN ('market_features_5m','market_features_1h','market_features_1d');

SELECT coalesce(array_agg(j.job_id),ARRAY[]::integer[]) AS retired_job_ids
FROM timescaledb_information.continuous_aggregates ca
JOIN timescaledb_information.jobs j
  ON j.hypertable_schema=ca.materialization_hypertable_schema
 AND j.hypertable_name=ca.materialization_hypertable_name
WHERE ca.view_schema='public'
  AND ca.view_name IN ('market_features_5m','market_features_1h','market_features_1d')
\gset
\i scripts/migrate_drop_feature_aggregates.sql

-- 三者均应为 NULL；下一查询应为零行。
SELECT to_regclass('market_features_5m'),to_regclass('market_features_1h'),
       to_regclass('market_features_1d');
SELECT job_id,proc_name FROM timescaledb_information.jobs
WHERE job_id=ANY(:'retired_job_ids'::integer[]);
-- 确认 status_1h 与全部 P0 汇总仍在，对照迁移前记录。
SELECT view_name FROM timescaledb_information.continuous_aggregates
WHERE view_schema='public' ORDER BY view_name;
```

迁移分为六个独立、可重跑的事务，不使用 CASCADE。禁止外层 BEGIN 或
--single-transaction 把它们重新包成一个事务：

1. T1（lock_timeout=2s）：通过 continuous_aggregates 的物化表 schema/name
   对应 jobs，仅选三个旧视图的 policy_refresh_continuous_aggregate 作业，
   alter_job(job_id, scheduled => false, if_exists => true)，然后 COMMIT。
   视图或作业不存在则跳过。这里只暂停后续调度，不取消正在执行的刷新。
2. T2 只读元数据，轮询这三个作业是否为 Running，或是否仍有会话持有当前库
   的对应 advisory lock。每次清除统计快照，轮询间隔最多 0.2 秒，等待预算
   60 秒。超时列出作业 ID，提示 ROLLBACK 后重跑整个脚本。排空后提交。
3. T3 依次处理 5m、1h、1d，每个视图单独提交。会话临时函数封装
   remove_continuous_aggregate_policy(..., if_exists => true)，最后一个
   策略事务删除该函数。每次删除在子事务内执行，遇到 deadlock_detected 或
   lock_not_available 时回滚该次尝试并短暂等待。每个视图最多尝试 5 次，
   8 秒截止后不再发起重试，间隔最多 0.2 秒，单次锁等待仍受 2 秒限制。
   每个策略删除调用另有 10 秒 statement_timeout，覆盖仍在运行的最后一次
   尝试。耗尽预算或取消时报告视图和原始错误，提示 ROLLBACK 后重跑整个脚本。
4. T4（lock_timeout=2s）删除三个物化视图后提交。

TimescaleDB 2.17.2 删除单个策略时先取得该作业的 exclusive advisory lock，
随后在删除统计行时取得共享目录 bgw_job_stat 的 ShareRowExclusiveLock，
并持有到事务结束。刷新 worker 持有作业 advisory lock，同时需要这个目录锁
记录作业结束。若 T3 在同一事务中删除多个策略，前一个策略留下的目录锁
会阻塞后一个 worker，而 T3 正在等后一个 worker 的作业锁。逐视图提交释放
这个目录锁，失败时回滚子事务也会释放当次删除已取得的锁。

2.17.2 的作业锁键是 (数据库 OID, 作业 ID, 0, 29749)，在 pg_locks 中
分别对应 database、classid、objid、objsubid。worker 先取得会话作业锁，
再报告 application_name，因而 T2 可在 job_stats 显示 Running 之前观察到
锁，并持续观察到 worker 释放它。调度器在实际启动 worker 前已释放自己的
事务作业锁，因此 T2 仍可能错过尚未拿锁的 worker。T3 若先取得作业锁，
迟到的 worker 随后会发现作业已删除。若 worker 先拿锁，单视图事务会在
取得统计目录写锁之前等待作业锁，遇到暂时性锁错误则回滚重试。

- 锁键与 worker 启动顺序见 [job.c:515–521](https://github.com/timescale/timescaledb/blob/2.17.2/src/bgw/job.c#L515-L521)、[utils.h:103–104](https://github.com/timescale/timescaledb/blob/2.17.2/src/utils.h#L103-L104)、[job.c:1149–1186](https://github.com/timescale/timescaledb/blob/2.17.2/src/bgw/job.c#L1149-L1186) 和 [scheduler.c:305–357](https://github.com/timescale/timescaledb/blob/2.17.2/src/bgw/scheduler.c#L305-L357)。
- 删除与结束写入的取锁顺序见 [job.c:686–731](https://github.com/timescale/timescaledb/blob/2.17.2/src/bgw/job.c#L686-L731)、[job_stat.c:45–66](https://github.com/timescale/timescaledb/blob/2.17.2/src/bgw/job_stat.c#L45-L66)、[job_stat.c:111–119](https://github.com/timescale/timescaledb/blob/2.17.2/src/bgw/job_stat.c#L111-L119) 和 [job_stat.c:658–679](https://github.com/timescale/timescaledb/blob/2.17.2/src/bgw/job_stat.c#L658-L679)。

任一步失败，当前会话先 ROLLBACK，按安排重跑整个脚本，不延长锁等待。
T1 已提交后作业保持暂停。T3 部分提交时，三个视图仍在，已提交的策略删除
会保留，剩余策略保持暂停。重跑会跳过已删除的策略并继续。撤销时运行回滚
脚本，仍存在的暂停策略须按先前记录的作业 ID
显式 alter_job(job_id, scheduled => true) 恢复调度；仅重复 add policy 不会
替已有暂停策略重新启用。排空至删除期间不要并行恢复调度或手动 run_job。

### alter_job 加锁核对（固定 TimescaleDB 2.17.2 源码）

此结论来自源码审阅，不是本机实测：对这些刷新策略仅设置 scheduled=false
不会取得与刷新冲突的物化表关系锁。它并非完全无锁，会持有作业咨询锁、
目录关系锁及目录行锁；这些不构成上述物化表锁反序。

- [job_api.c:182–212、282–494](https://github.com/timescale/timescaledb/blob/2.17.2/tsl/src/bgw_policy/job_api.c#L182-L212)：
  job_alter → find_job 取得作业 RowShare 咨询锁，然后更新 scheduled。
- [job.c:703–842](https://github.com/timescale/timescaledb/blob/2.17.2/src/bgw/job.c#L703-L842)：
  update_by_id 对 BGW_JOB 目录使用 RowExclusiveLock 和 LockTupleExclusive；
  保留配置时仍执行 job_config_check，不能假定只改布尔值就跳过校验。
- [刷新配置校验](https://github.com/timescale/timescaledb/blob/2.17.2/tsl/src/bgw_policy/job.c#L356-L396)
  读取 hypertable/continuous_agg/维度/桶函数元数据，不调用刷新执行函数；
  [continuous_agg.c:550–568、681–713](https://github.com/timescale/timescaledb/blob/2.17.2/src/ts_catalog/continuous_agg.c#L681-L713)
  的 RowExclusiveLock 属于 CONTINUOUS_AGG 目录，不是实际物化表。
- [job_stats 视图](https://github.com/timescale/timescaledb/blob/2.17.2/sql/views.sql#L31-L68)
  以 pg_stat_activity 判断 Running，且该判断优先于 scheduled=false 的 Paused。
  因此 T2 每次调用 pg_stat_clear_snapshot，不能把暂停等同于已经退出。

CI 连续 20 次重建三视图及刷新策略后立即执行迁移，保留后台调度器，覆盖
策略首次运行与迁移竞争的实际窗口；逐轮断言三视图及三作业消失、其他聚合
与作业不变。另覆盖暂停、排空和三个逐视图策略删除事务分别提交后中断重跑。
集成测试检查旧任务 ID 消失，其他聚合、其策略和分钟行均不变。新库不创建
旧聚合，init_db.sql 原本就没有这三者，无需新增 DROP 镜像。新建流程仍为
init_db → migrate_m2 → 后续迁移。本轮仅写测试代码，没有本机执行结果。

## 回滚与手动逐日重建

运行 scripts/rollback_drop_feature_aggregates.sql 即恢复三个视图的旧定义、
索引及刷新策略，可重复运行，不依赖旧版 migrate_m2.sql 或 Git 历史。
WITH NO DATA 不会在回滚事务中自动回填。新恢复的仍是状态盲结果，不可当作
状态感知归档；手动重建仅在确有需要且用户安排资源后进行。

在回滚 COMMIT 之后，另开/继续普通 psql 会话运行以下手动步骤；不能包在
BEGIN、DO 或 psql -1 中。每个 UTC 日、每个视图一条 CALL，各自提交。范围
取自仍存在的 market_features_1m 行；首尾按完整 UTC 日覆盖，边缘日仅能重建
仍保留的分钟，空洞不会凭空恢复。回滚刷新策略的 59 天窗口不会补齐更早历史。

```sql
\set ON_ERROR_STOP on
\set AUTOCOMMIT on
\set ECHO queries
\timing on
SET TIME ZONE 'UTC';
WITH bounds AS (
    SELECT date_trunc('day',min(time)) AS first_day,
           date_trunc('day',max(time))+INTERVAL '1 day' AS stop
    FROM market_features_1m
)
SELECT format(
    'CALL refresh_continuous_aggregate(%L, %L::timestamptz, %L::timestamptz);',
    view_name,day,day+INTERVAL '1 day'
)
FROM bounds CROSS JOIN LATERAL generate_series(
    first_day,stop-INTERVAL '1 day',INTERVAL '1 day'
) AS days(day)
CROSS JOIN (VALUES ('market_features_5m'),('market_features_1h'),
                   ('market_features_1d')) AS views(view_name)
ORDER BY day,view_name
\gexec
```

CI 自动发现 migrate_drop_feature_aggregates.sql 及同名 rollback，执行
migrate → rollback → re-migrate，无自动历史 backfill。另有静态脚本契约和
独立数据库测试，覆盖重复迁移/回滚、刷新策略清理、其他聚合不变及全新库
schema parity；历史来源状态测试继续保留旧版本的兼容验证，再检查退役结果。
这些新增测试本机均未执行。
