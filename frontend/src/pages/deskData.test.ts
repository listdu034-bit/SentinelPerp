// @vitest-environment jsdom
import { describe, expect, it } from 'vitest';
import { jointView, settlement, decision, type LogRow, type Stats, type Watch } from './deskData';
import { linePath } from './DeskChart';

const stats: Stats = { price: .15, ls: .55, tp: 1.2, funding: -.000038, oi: 4_200_000 };
const watch: Watch = {
  symbol: 'EDEN-USDT-SWAP', band: 'watch', multiple: 3, low30: .05, ls_min: .26, tp_max: 1.785, stats,
};

describe('desk signal interpretation', () => {
  it.each([
    [.69, .94, -.0001, '散户一边倒做空', '大户的钱偏空', '空头在付费率'],
    [.7, .95, -.000099, '散户偏空', '大户多空差不多', '费率正常'],
    [.99, 1.099, .000099, '散户偏空', '大户多空差不多', '费率正常'],
    [1, 1.1, .0001, '散户已经转成做多', '大户的钱在做多', '多头在付费率 0.010%'],
  ])('describes ratios %s / %s and funding %s', (ls, tp, funding, retail, top, fund) => {
    const { story } = jointView({ ...stats, ls, tp, funding });
    for (const text of [retail, top, fund, 'OI $4.2M']) expect(story).toContain(text);
  });

  it('uses both limits for retail progress and caps top progress at one', () => {
    const result = jointView(stats, watch);
    expect(result.retailProgress).toBeCloseTo(.55);
    expect(result.topProgress).toBe(1);
    expect(result.stageShort).toBe('半亮');
    expect(result.stage).toBe('大户已在撤，散户还没追多');
    expect(result.story).toContain('比 11 天高点少了 33%');
    expect(result.topText).toContain('✓');
    expect(jointView({ ...stats, ls: 1.2 }, { ...watch, ls_min: .8 }).retailProgress).toBeCloseTo(.75);
    expect(jointView({ ...stats, ls: 1.2, tp: 1.8 }, watch).topProgress).toBe(0);
    expect(jointView({ ...stats, ls: 1, tp: .7 }, { ...watch, ls_min: .5, tp_max: 1 }).stageShort).toBe('亮灯');
    expect(jointView({ ...stats, tp: .9 }, { ...watch, tp_max: 1 }).story).toContain('少了 10%');
  });

  it('preserves invalid source gaps in the narrative, conditions and line', () => {
    const result = jointView({ price: null, ls: null, tp: null, funding: null, oi: null }, watch);
    expect(result.retailProgress).toBeNull();
    expect(result.topProgress).toBeNull();
    expect(result.story).toContain('费率 —，OI —');
    expect(linePath([1, null, 2, 3], index => index * 10, 0, 20)).toBe('M0 20  M20 10 L30 0');
  });
});

const trade: LogRow = {
  id: 1, time: '2026-12-13T05:01:00Z', symbol: 'EDEN-USDT-SWAP', side: 'long', status: 'closed',
  reason: '', exit_reason: 'tp', trigger_kind: 'tp', entry_px: 10, exit_px: 9, tp_px: 11, sl_px: 9,
  pnl_usdt: -11.99, real_kind: 'sl', real_ret: -.05, sig_trade_kind: 'tp', sig_trade_ret: .099,
};

it('uses the replay for filled orders and signal settlements for failed or skipped orders', () => {
  expect(decision(trade)).toEqual({ action: '平仓', reason: '模拟盘假价格触发止盈' });
  expect(settlement(trade)).toEqual({ kind: '止损', ret: -.05 });
  for (const status of ['failed', 'skipped']) {
    expect(settlement({ ...trade, status })).toEqual({ kind: '止盈', ret: .099 });
  }
});
