const translated = (mapping: Record<string, string>) => (value: string) => mapping[value] ?? value;
export const streamLabels = { candles:'K 线', trades:'成交', funding_rates:'资金费率', open_interest:'持仓量', liquidations:'清算', orderbook_snapshots:'盘口快照', quality_logs:'质量日志' };
export const dataTypeLabels = { trade:'成交', trades:'成交', book:'盘口', orderbook:'盘口', funding:'资金费率', funding_rate:'资金费率', open_interest:'持仓量', candle:'K 线', candles:'K 线', liquidation:'清算' };
export const issueLabels = { latency:'数据延迟', out_of_order:'乱序', staleness:'数据陈旧', gap:'成交 ID 断档', validation:'数据校验失败', trade_latency:'成交延迟', stale_data:'数据陈旧', trade_id_gap:'成交 ID 断档' };
export const streamLabel = translated(streamLabels);
export const dataTypeLabel = translated(dataTypeLabels);
export const issueLabel = translated(issueLabels);
export const severityLabel = translated({warning:'警告',error:'错误'});
export const qualityWindowLabel = translated({unavailable:'暂无数据'});
export const taskLabel = translated({pending:'排队中',running:'分析中',completed:'已完成',failed:'失败'});
export const phaseLabel = translated({accumulation:'吸筹',markup:'拉升',distribution:'派发',markdown:'下跌',unknown:'未知'});
export const turningLabel = translated({breakout:'突破',reversal:'反转',acceleration:'加速',exhaustion:'衰竭'});
export const featureLabel = translated({oi:'持仓量（张）',oi_usd:'持仓金额（美元）',oi_delta:'持仓变化（张）',oi_change_pct:'持仓变化（%）',oi_volume_ratio:'持仓 / 成交量',funding_rate:'资金费率',volume:'成交量（张）',volume_usd:'成交额（美元）',delta_usd:'净流入（美元）',buy_sell_ratio:'买卖比',obi:'盘口失衡',spread_bps:'点差（bps）',quality:'质量',coverage:'覆盖率',price_open:'开盘价',price_high:'最高价',price_low:'最低价',price_close:'收盘价',long_liq_usd:'多头清算（美元）',short_liq_usd:'空头清算（美元）',trade_count:'成交笔数',age_seconds:'数据年龄（秒）',confidence:'置信度',price_change_pct:'价格变化（%）',volatility:'波动率',amplitude_pct:'振幅（%）',buy_volume_usd:'主动买入（美元）',sell_volume_usd:'主动卖出（美元）',cvd:'累计成交量差',avg_trade_size_usd:'平均成交额（美元）',funding_trend:'资金费率变化',bid_depth_10:'买盘十档深度（张）',ask_depth_10:'卖盘十档深度（张）',liq_count:'清算笔数',liq_imbalance:'清算失衡',liquidation_intensity:'清算强度',liquidation_long_short_ratio:'多空清算比',source_flags:'数据源标志',revision_count:'修订次数'});
export const featureLabelForVenue = (value: string, venue?: string) => {
  const label = featureLabel(value);
  return venue === 'binance' ? label.replace('（张）', '（币）') : label;
};
