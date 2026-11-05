import {expect,it} from 'vitest';
import {streamLabel,dataTypeLabel,issueLabel,issueLabels,severityLabel,turningLabel} from './labels';
import {bytes,shortTime} from './format';
import {remaining} from './components/Expiry';
it('translates every emitted quality issue and preserves unknown backend values',()=>{
  for(const issue of ['latency','out_of_order','staleness','gap','validation']) expect(issueLabel(issue)).not.toBe(issue);
  expect(Object.keys(issueLabels)).toHaveLength(8);
  expect(streamLabel('candles')).toBe('K 线');
  expect(dataTypeLabel('orderbook')).toBe('盘口');
  expect(severityLabel('error')).toBe('错误');
  expect(issueLabel('future_issue')).toBe('future_issue');
});
it('formats storage, local compact timestamps and expiry without fabricating missing data',()=>{
  expect(bytes(24576)).toBe('24.0 KB');
  expect(bytes(1048576)).toBe('1.0 MB');
  expect(bytes(1073741824)).toBe('1.0 GB');
  expect(bytes(null)).toBe('—');
  expect(shortTime('invalid')).toBe('—');
  expect(remaining('2026-01-01T00:01:01Z',Date.parse('2026-01-01T00:00:00Z'))).toBe('1:01');
  expect(remaining('2026-01-01T00:00:00Z',Date.parse('2026-01-01T00:01:00Z'))).toBe('已过期');
});
it('translates unavailable status windows and formats zero storage without decimals',async()=>{
 const {qualityWindowLabel}=await import('./labels');
 expect(qualityWindowLabel('unavailable')).toBe('暂无数据');
 expect(qualityWindowLabel('future_window')).toBe('future_window');
 expect(bytes(0)).toBe('0 KB');
});
it.each([
 ['breakout','突破'],['reversal','反转'],['acceleration','加速'],['exhaustion','衰竭'],
])('translates backend turning point kind %s', (kind,label)=>{
 expect(turningLabel(kind)).toBe(label);
});
it('preserves unsupported and unknown turning point kinds',()=>{
 for(const kind of ['volume_spike','support','resistance','future_kind']) expect(turningLabel(kind)).toBe(kind);
});
