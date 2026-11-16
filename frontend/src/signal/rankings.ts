import { analysisDurations, type Analysis } from '../m2';
import { metrics, validValue, type CrossSectionRow, type FocusWindow, type Metric } from '../screener';

export const boardDefinitions = [
  { id: 'gain', title: '涨幅', unit: '价格变化', metric: 'price', direction: 'positive', tone: 'up', secondary: 'volume' },
  { id: 'loss', title: '跌幅', unit: '价格变化', metric: 'price', direction: 'negative', tone: 'down', secondary: 'volume' },
  { id: 'volume', title: '成交额', unit: '成交额', metric: 'volume', direction: 'all', tone: '', secondary: 'price' },
  { id: 'delta', title: '净流入', unit: '主动买 − 主动卖', metric: 'delta', direction: 'positive', tone: 'up', secondary: 'volume' },
  { id: 'oi', title: '持仓增幅', unit: 'OI 变化', metric: 'oi', direction: 'positive', tone: 'up', secondary: 'price' },
  { id: 'liq', title: '清算额', unit: '多头 + 空头', metric: 'longLiq', direction: 'positive', tone: '', secondary: 'liquidations' },
] as const;
export type BoardId = typeof boardDefinitions[number]['id'];
export interface RankedRow {
  row: CrossSectionRow;
  value: number;
  secondary?: number;
  long?: number;
  short?: number;
}
export function rankingBoards(rows: CrossSectionRow[], window: FocusWindow) {
  const fields = metrics(window);
  const metric = (id: string) => fields.find(field => field.id === id)!;
  return boardDefinitions.map(definition => {
    const primary = metric(definition.metric);
    const secondaryMetric = definition.secondary === 'liquidations' ? undefined : metric(definition.secondary);
    const valid: RankedRow[] = rows.flatMap<RankedRow>(row => {
      if (definition.id === 'liq') {
        const long = validValue(row, primary), short = validValue(row, metric('shortLiq'));
        if (long === undefined || short === undefined || !Number.isFinite(long + short)) return [];
        return [{ row, value: long + short, long, short }];
      }
      const value = validValue(row, primary);
      return value === undefined ? [] : [{ row, value, secondary: validValue(row, secondaryMetric!) }];
    });
    const top = valid.filter(({value}) => definition.direction === 'positive' ? value > 0 : definition.direction === 'negative' ? value < 0 : true)
      .sort((a,b) => (definition.direction === 'negative' ? a.value-b.value : b.value-a.value) || a.row.symbol.localeCompare(b.row.symbol)).slice(0,10);
    const excluded = rows.length-valid.length;
    const empty = rows.length && excluded === rows.length ? `${excluded} 个合约 ${window} 状态不全，未参与排名` : rows.length ? '本窗口没有符合条件的合约' : '暂无该分钟的合约结果';
    return { ...definition, primary, secondaryMetric, top, excluded, participants: valid.length, total: rows.length,
      maximum: Math.max(0,...top.map(item=>Math.abs(item.value))), empty };
  });
}
export type RankingBoard = ReturnType<typeof rankingBoards>[number];
export const secondaryText = (item: RankedRow, metric: Metric) => item.secondary === undefined ? '—' : metric.format(item.secondary);
export function rankingTask(tasks: Analysis[], symbol: string, window: FocusWindow) {
  if (window === '72h') return undefined;
  return tasks.find(task => task.symbol === symbol && Date.parse(task.end_time)-Date.parse(task.start_time) === analysisDurations[window]);
}
export function liquidationBar(item: RankedRow, maximum: number) {
  return { long: maximum > 0 ? (item.long ?? 0)/maximum*100 : 0, short: maximum > 0 ? (item.short ?? 0)/maximum*100 : 0 };
}
