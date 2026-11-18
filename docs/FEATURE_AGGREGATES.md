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

## 迁移后的保留约定

- market_features_1m 保留 60 天。
- 唯一特征聚合是截面使用的状态感知 market_features_status_1h，无 retention
  policy；其成交/清算有效分钟计数与有效行部分和，不是完整的长期特征归档。
- 目前没有超过 60 天的特征归档。未来归档必须包含各来源的有效分钟计数，
  且仅对有效行计算数值，保留 ZERO、NULL、STALE、INVALID 的区别。
- candles_*、*_daily、*_hourly 的 P0 汇总及保留策略均不变。

## 部署与核验（CI 通过后须用户明确批准，当前不执行）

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

迁移分为四个独立、幂等事务，不使用 CASCADE。禁止外层 BEGIN 或
--single-transaction 把它们重新包成一个事务：

1. T1（lock_timeout=2s）：通过 continuous_aggregates 的物化表 schema/name
   对应 jobs，仅选三个旧视图的 policy_refresh_continuous_aggregate 作业，
   alter_job(job_id, scheduled => false, if_exists => true)，然后 COMMIT。
   视图或作业不存在则跳过。这里只暂停后续调度，不取消正在执行的刷新。
2. T2：通过 job_stats 轮询这些作业不再是 Running；每次最多等待 0.2 秒，
   用 clock_timestamp 限制总等待 60 秒，并清除统计快照以观察实际变化。
   只读元数据，不锁视图或物化表，不移除策略。超时明确报错，列出未退出
   的作业 ID 并提示作业已暂停、ROLLBACK 后重跑脚本；成功则 COMMIT。
3. T3（lock_timeout=2s）：确认视图仍存在后，调用
   remove_continuous_aggregate_policy(..., if_exists => true)，然后 COMMIT。
4. T4（lock_timeout=2s）：DROP 三个物化视图并 COMMIT，删除旧物化表。

直接 DROP 与此前两事务方案都存在锁反序：remove policy 也会先锁物化表，
再等待作业锁，而刷新可能持有作业锁、等待该表。仅把 remove 和 DROP 拆开
不足以避免；必须先暂停调度并等正在运行的刷新退出，再移除策略和视图。

任一步失败，当前会话先 ROLLBACK，按安排重跑整个脚本，不延长锁等待。
T1 已提交后作业保持暂停，T2/T3 失败不会自动恢复刷新；T3 已提交则视图
仍在但策略已移除。重跑会跳过已完成部分并继续。撤销时运行回滚脚本，
若 T1 已提交而 T3 尚未完成，已有策略仍暂停，须按先前记录的作业 ID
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

CI 连续 5 次重建三视图及刷新策略后立即执行迁移，不停用后台调度器，覆盖
策略首次运行与迁移竞争的实际窗口；逐轮断言三视图及三作业消失、其他聚合
与作业不变。不使用手动 run_job 的咨询锁时序假设；另覆盖 T1、T2、T3 各自提交后中断重跑。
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
