# TanStack Table 自动分页重置循环修复

基线 7f991de。本任务只改前端及测试，未部署；本机未运行测试、构建、npm、Docker，
未访问生产。部署为 frontend 镜像更新，需要用户另行批准。

## 根因

MarketMinutes 在每次渲染时执行 rows.slice(0,limit)，把新数组传给 TanStack 8.21.3。
getCoreRowModel 因 data 引用变化重新计算，并请求 _autoResetPageIndex；注册后此操作
排队更新 pagination 对象，触发 useReactTable 内部 setState。下一次渲染又得到新的
slice，因此形成自维持循环。按 main 源码确认，MarketMinutes 的新 Profiler 回归在
main 上不会 settle（本机未运行 main；回归计数超过上限即抛错，避免 CI 被无限循环卡死）。
SignalTable 的分页重置同样无意义；Screener 父级每次渲染都新建筛选结果、字段和尺度，
还令列定义不断变化，放大搜索/状态更新时的渲染成本。两处统一稳定引用并关闭分页重置。

## 实现与依赖

- MarketMinutes.data 用 useMemo(rows,limit) 缓存 slice；原 columns 的 phone 依赖保留。
- Screener 使用稳定 EMPTY_ROWS；fields 依赖 focus；筛选排序依赖 all/search/
  sortMetric/sort.order；scales 依赖 all/fields。筛选不修改原始 rows。
- Pulse 元素依赖 all/focus/phone；Inspector 依赖 selected/pointTime/focus，避免在
  搜索未改变其输入时重算统计和 Radix 子树。过滤约 289 行，未引入 deferred 状态。
- SignalTable.fields 依赖 window/priority；columns 依赖 fields/scales；sorting 依赖
  sort.id/sort.order；受控 state 依赖 sorting。
- 两处 useReactTable 都显式 autoResetPageIndex:false，并注释无分页的原因。
- MarketSearch 独立持有 search/error、focus ref、submit、/ shortcut 和 symbol 变化
  清空逻辑；Market 不再因每个字符更新而重算行情、渲染 CandleChart/MarketMinutes。
  原有大写、resolveMarket、错误文案、快捷键修饰键/输入框/弹层保护与 DOM/class 不变。

全项目检索只有这两处 useReactTable。其他 Radix Controls/Inspector 组件没有观察到
由不稳定数组驱动 setState 的同类闭环；除上述输入隔离与缓存外不作额外重构。
无样式、外观、排序规则、数据请求或后端改动。

## 测试代码（由 CI 执行）

- signal/Table.reset.test.tsx 使用真实 TanStack core、React Profiler，隔离 viewport
  测量与 Tooltip。父级先换等内容新数组，再换长度相同但数值更新的数组。
  每次检查 ≤3 commits、后续 settle 不再增长、值更新可见；无分页的隔离环境进一步
  要求只有一次 parent commit，也捕获 SignalTable 旧的多余 reset commit。
- Market.interaction.test.tsx 监视实际 MarketMinutes 的外层调用及 CandleChart，
  输入 e/et/eth 后断言两者及 rolling hook 都未再渲染/调用；提交后导航 ETH 并清空搜索。
  保留原有 / 聚焦、非法合约提示、大小写、手机弹层与显示更多测试。
- Screener.test.tsx 在真实 SignalTable 外加 Profiler，输入 b/bt/btc 后检查筛选结果、
  每次 ≤3 commits 且稳定、p95 计算次数不增长；清空后恢复全量。
  计数熔断只对本回归用例启用，避免干扰其他既有交互测试。

这些是源码分析和测试断言，不是本机测试结果。禁止在本轮运行测试或构建。
