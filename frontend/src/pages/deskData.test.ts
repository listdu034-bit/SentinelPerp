// @vitest-environment jsdom
import { describe, expect, it } from 'vitest';
import {
  botChipState, bpsPercent, compactCoins,
  deskLivePositions, deskLiveState,
  formatAge, formatFreshStartNotice, formatMonthDay,
  formatPickDuration, formatPickMissing, formatPickPct,
  FRESH_START_FULL_HOURS,
  fundingPercent, heatCellColor, isFreshStartAccumulating,
  lagClock, lagSource, lagTone, linePath, mergeLiveCoin,
  nearMissPips, neighbourClassDisplay, parseCoinTag, parseCoinTags,
  pickExitReasonLabel, pickStateDisplay, pipVisualTone,
  price, resolveCoin, retTone, searchDeskStars,
  signedPercent, summarizePips,
  type DeskData, type LiveCoinData, type StarCoin,
} from './deskData';
import { elapsedMinutesSince, formatHeldMinutes, formatUsdtSigned } from './orderProgress';
import type { LiveAutoStatusResponse } from '../types';

const makeCoin = (overrides: Partial<StarCoin> = {}): StarCoin => ({
  symbol: 'MEME-USDT-SWAP',
  vol_x: 4.5,
  price: 0.00037,
  change_24h: 0.188,
  ls: 1.37,
  tp: 0.88,
  funding: -0.0025,
  oi: 1_200_000,
  oi_coins: 3_243_243_243,
  ...overrides,
});

describe('desk neon data helpers', () => {
  it('formats funding, bps, returns, lag clock, heat cells, and held helpers', () => {
    expect(bpsPercent(-41)).toBe('−0.41%');
    expect(bpsPercent(0)).toBe('0.00%');
    expect(fundingPercent(-0.0025, 3)).toBe('−0.250%');
    expect(fundingPercent(0.0001, 3)).toBe('+0.010%');
    expect(signedPercent(0.188, 1)).toBe('+18.8%');
    expect(signedPercent(-0.042, 1)).toBe('−4.2%');
    expect(compactCoins(5_660_000)).toBe('5.66M');
    expect(compactCoins(12_400)).toBe('12.4k');
    expect(price(0.06304056)).toBe('0.0630406');
    expect(retTone(0.05)).toBe('dn-up');
    expect(retTone(-0.02)).toBe('dn-down');
    expect(retTone(0)).toBe('');
    expect(retTone(null)).toBe('dn-muted');
    expect(formatUsdtSigned(12.5)).toBe('+$12.50');
    expect(formatUsdtSigned(-3.1)).toBe('−$3.10');
    expect(formatUsdtSigned(null)).toBe('—');
    expect(formatHeldMinutes(0.2)).toBe('<1m');
    expect(formatHeldMinutes(45)).toBe('45m');
    expect(formatHeldMinutes(95)).toBe('1h35m');
    expect(formatHeldMinutes(120)).toBe('2h');
    expect(elapsedMinutesSince('2026-12-15T14:00:00Z', Date.parse('2026-12-15T14:30:00Z'))).toBe(30);
    expect(lagClock('2026-12-15T14:32:31Z', Date.parse('2026-12-15T14:35:12Z'))).toBe('2:41');
    expect(lagClock(null, Date.parse('2026-12-15T14:35:12Z'))).toBe('—');
    const now = Date.parse('2026-12-15T14:35:00Z');
    expect(lagTone('2026-12-15T14:30:00Z', now)).toBe('');
    expect(lagTone('2026-12-15T14:29:59Z', now)).toBe('dn-counter-amber');
    expect(lagTone('2026-12-15T14:25:00Z', now)).toBe('dn-counter-amber');
    expect(lagTone('2026-12-15T14:24:59Z', now)).toBe('dn-counter-red');
    expect(lagTone(null, now)).toBe('');
    const baseHeader = {
      contracts: 1, latest_final_minute: '2026-12-15T14:27:00Z', bot_enabled: false, bot_paused: true,
    };
    expect(lagSource({ ...baseHeader, pipeline: { latest_minute: '2026-12-15T14:33:00Z' } }))
      .toBe('2026-12-15T14:33:00Z');
    expect(lagSource({ ...baseHeader, pipeline: { latest_minute: null } }))
      .toBe('2026-12-15T14:27:00Z');
    expect(lagSource(undefined)).toBeNull();
    expect(heatCellColor(0)).toBe('#0E1822');
    expect(heatCellColor(50)).toMatch(/^rgba\(255,210,63,0\.\d{2}\)$/);
    expect(heatCellColor(2108)).toBe('rgba(255,210,63,1.00)');
  });

  it('formats bot chip for running, paused, and disarmed states', () => {
    const base = {
      contracts: 10, latest_final_minute: null, pipeline: { time: '2026-12-15T00:00:00Z' },
    };
    expect(botChipState(undefined))
      .toEqual({ label: '自动交易 —', tone: 'paused', active: false });
    expect(botChipState({
      ...base, bot_enabled: true, bot_paused: false,
      bot_state: 'running', bot_directions: '多空', bot_disarm_reason: null,
    })).toEqual({ label: '自动交易 运行中 · 多空', tone: 'running', active: true });
    expect(botChipState({
      ...base, bot_enabled: true, bot_paused: false,
      bot_state: 'running', bot_directions: '只做多', bot_disarm_reason: null,
    })).toEqual({ label: '自动交易 运行中 · 只做多', tone: 'running', active: true });
    expect(botChipState({
      ...base, bot_enabled: true, bot_paused: false,
      bot_state: 'running', bot_directions: '只做空', bot_disarm_reason: null,
    })).toEqual({ label: '自动交易 运行中 · 只做空', tone: 'running', active: true });
    expect(botChipState({
      ...base, bot_enabled: false, bot_paused: true,
      bot_state: 'paused', bot_directions: null, bot_disarm_reason: null,
    })).toEqual({ label: '自动交易 已暂停', tone: 'paused', active: false });
    expect(botChipState({
      ...base, bot_enabled: false, bot_paused: true,
      bot_state: 'disarmed', bot_directions: '多空', bot_disarm_reason: 'daily_stop',
    })).toEqual({ label: '自动停止 · 日亏停机', tone: 'disarmed', active: false });
    expect(botChipState({
      ...base, bot_enabled: false, bot_paused: true,
      bot_state: 'disarmed', bot_directions: '多空', bot_disarm_reason: 'exchange_errors',
    })).toEqual({ label: '自动停止 · 交易所连续报错', tone: 'disarmed', active: false });
    expect(botChipState({
      ...base, bot_enabled: false, bot_paused: true,
      bot_state: 'disarmed', bot_directions: '多空', bot_disarm_reason: 'key_invalid',
    })).toEqual({ label: '自动停止 · 密钥失效', tone: 'disarmed', active: false });
    expect(botChipState({
      ...base, bot_enabled: false, bot_paused: true,
      bot_state: 'disarmed', bot_directions: '多空', bot_disarm_reason: 'custom_halt',
    })).toEqual({ label: '自动停止 · custom_halt', tone: 'disarmed', active: false });
    expect(botChipState({ ...base, bot_enabled: false, bot_paused: true }))
      .toEqual({ label: '自动交易 已暂停', tone: 'paused', active: false });
    expect(botChipState({ ...base, bot_enabled: true, bot_paused: false }))
      .toEqual({ label: '自动交易 运行中', tone: 'running', active: true });
  });

  it('resolves arbitrary extra_coins symbols and searches stars by symbol prefix first', () => {
    const extra = makeCoin({ symbol: 'OLD-USDT-SWAP', change_24h: -0.05 });
    const stars = [
      makeCoin({ symbol: 'B-USDT-SWAP', change_24h: null, vol_x: null }),
      makeCoin({ symbol: 'A-USDT-SWAP', change_24h: 0.25, vol_x: 3.0 }),
      makeCoin({ symbol: 'BA-USDT-SWAP', change_24h: -0.15, vol_x: 12.0 }),
    ];
    const data: DeskData = {
      header: {
        contracts: 3, latest_final_minute: null, bot_enabled: false, bot_paused: true,
        pipeline: { time: '2026-12-15T10:00:00Z' },
      },
      default_symbol: 'A-USDT-SWAP',
      stars,
      extra_coins: { 'OLD-USDT-SWAP': extra },
      heat_mode: 'top_liq',
      heat_end: '2026-12-15T09:57:00Z',
      heat: [],
    };
    expect(resolveCoin(data, 'OLD-USDT-SWAP')?.symbol).toBe('OLD-USDT-SWAP');
    expect(resolveCoin(data, undefined)?.symbol).toBe('A-USDT-SWAP');
    expect(searchDeskStars(stars, '')).toEqual([]);
    expect(searchDeskStars(stars, 'a').map(s => s.symbol)).toEqual([
      'A-USDT-SWAP', 'BA-USDT-SWAP',
    ]);
  });

  it('preserves null gaps in linePath', () => {
    expect(linePath([1, null, 2, 3], index => index * 10, 0, 20)).toBe('M0.0 20.0  M20.0 10.0 L30.0 0.0');
  });

  it('formats honest ages and merges live coin values', () => {
    const now = Date.parse('2026-12-15T14:35:12Z');
    expect(formatAge('2026-12-15T14:35:09Z', now)).toBe('3 秒前');
    expect(formatAge('2026-12-15T14:33:00Z', now)).toBe('2 分钟前');
    expect(formatAge('2026-12-15T12:35:12Z', now)).toBe('2 小时前');
    expect(formatAge(null, now)).toBeNull();

    const base = makeCoin({
      symbol: 'FALL-USDT-SWAP',
      price: 1.0,
      funding: -0.0005,
      ls: 1.1,
      tp: 0.9,
      oi_coins: 123_456,
    });
    const live: LiveCoinData = {
      symbol: 'FALL-USDT-SWAP',
      as_of: '2026-12-15T14:35:12Z',
      price: 0.94,
      price_at: '2026-12-15T14:35:09Z',
      price_age_seconds: 3,
      price_source: 'trade',
      funding: -0.0015,
      funding_at: '2026-12-15T14:35:08Z',
      funding_age_seconds: 4,
      ls: 1.35,
      ls_at: '2026-12-15T14:33:12Z',
      ls_age_seconds: 120,
      tp: 0.72,
      tp_at: '2026-12-15T14:33:12Z',
      tp_age_seconds: 120,
      ta: 1.48,
      ta_at: '2026-12-15T14:33:12Z',
      ta_age_seconds: 120,
    };
    const merged = mergeLiveCoin(base, live)!;
    expect(merged.price).toBe(0.94);
    expect(merged.funding).toBe(-0.0015);
    expect(merged.ls).toBe(1.35);
    expect(merged.tp).toBe(0.72);
    expect(merged.ta).toBe(1.48);
    expect(merged.oi_coins).toBe(123_456);

    expect(mergeLiveCoin(base, { ...live, symbol: 'OTHER-USDT-SWAP' })).toBe(base);
  });

  it('formats Binance fresh-start notice and disabled trading bot chip', () => {
    const base = {
      contracts: 512, latest_final_minute: null, bot_enabled: false, bot_paused: true,
    };
    const now = Date.parse('2026-12-21T13:12:00Z');
    expect(formatFreshStartNotice(base, now)).toBeNull();
    expect(isFreshStartAccumulating(base)).toBe(false);
    expect(formatFreshStartNotice({
      ...base, venue: 'binance', data_since: '2026-12-21T08:42:00Z', history_hours: 0.4,
    }, now)).toBe('数据自 12-21 起重新积累 · < 1 小时');
    expect(formatFreshStartNotice({
      ...base, venue: 'binance', data_since: '2026-12-21T08:42:00Z', history_hours: 4.5,
    }, now)).toBe('数据自 12-21 起重新积累 · 4.5 小时');
    expect(formatFreshStartNotice({
      ...base, venue: 'binance', data_since: '2026-12-21T08:42:00Z', history_hours: 72,
    }, now)).toBe('数据自 12-21 起重新积累 · 72 小时');
    const h72 = { ...base, venue: 'binance' as const, data_since: '2026-12-21T08:42:00Z', history_hours: 72 };
    expect(isFreshStartAccumulating(h72, FRESH_START_FULL_HOURS)).toBe(true);
    expect(isFreshStartAccumulating({ ...h72, history_hours: 720 }, FRESH_START_FULL_HOURS)).toBe(false);
    const published = {
      ...base,
      venue: 'binance' as const,
      data_since: '2026-11-05T00:00:00Z',
      history_hours: 1120,
    };
    expect(formatFreshStartNotice(published, now)).toBe('数据自 11-05 起 · 12-21 前无爆仓和盘口数据');
    expect(isFreshStartAccumulating(published, FRESH_START_FULL_HOURS)).toBe(false);
    expect(botChipState({
      ...base,
      venue: 'binance',
      bot_enabled: true,
      bot_paused: false,
      bot_state: 'running',
      bot_directions: '多空',
      trading_disabled_reason: '当前数据源为币安，OKX 下单已停用',
    })).toEqual({ label: '交易已停用', tone: 'paused', active: false });

    const sampleLive: LiveAutoStatusResponse = {
      venue: 'binance',
      trading_disabled: true,
      armed: false,
      allow_long: true,
      allow_short: true,
      order_source: 'jev',
      auto_leverage: 1,
      max_leverage: 20,
      sizing_mode: 'equal_split',
      pct: 0.05,
      max_positions: 5,
      daily_loss_pct: 0.03,
      cooldown_hours: 24,
      consecutive_errors: 0,
      disarm_reason: null,
      armed_at: null,
      disarmed_at: null,
      last_run: null,
      key_configured: true,
      jev_key_configured: false,
      open_count: 1,
      today_realized: 58.2,
      unrealized_pnl: 73.4,
      performance: {
        total_realized: 339.1, closed_count: 8, wins: 5, losses: 3, win_rate: 0.625,
        unrealized: 73.4, total: 412.5, today_realized: 58.2, fees_funding: -6.4,
        since: '2026-12-18T00:00:00Z', equity: 12345.67, total_pct: 0.034,
      },
      positions: [{
        id: 1, symbol: 'SOL-USDT-SWAP', side: 'long', status: 'open',
        entry_time: '2026-12-21T08:00:00Z', entry_px: 184, current_px: 188,
        size: 5, sl_px: 165, pnl_usdt: 20, return_pct: 0.02, source: 'jev',
        exit_status: 'none', exit_signal: null, exit_signal_label: null,
      }],
      closed_trades: [{
        id: 2, symbol: 'DOGE-USDT-SWAP', side: 'long',
        entry_time: '2026-12-20T08:00:00Z', closed_at: '2026-12-21T02:00:00Z',
        entry_px: 0.3, exit_px: 0.32, sl_px: 0.27, exit_reason: 'tp',
        exit_signal: null, exit_signal_label: null,
        pnl_usdt: 40, return_pct: 0.06, source: 'jev',
      }],
    };
    expect(deskLivePositions(sampleLive)).toEqual([]);
    const cleared = deskLiveState(sampleLive)!;
    expect(cleared.positions).toEqual([]);
    expect(cleared.closed_trades).toEqual([]);
    expect(cleared.performance).toBeUndefined();
    expect(cleared.open_count).toBe(0);

    const okxLive: LiveAutoStatusResponse = {
      ...sampleLive,
      venue: 'okx',
      trading_disabled: false,
    };
    expect(deskLivePositions(okxLive)).toHaveLength(1);
    expect(deskLiveState(okxLive)).toBe(okxLive);
  });

  it('parses cycle state tags (ignoring old r1/r2/r3 tags) and formats live pick helpers', () => {
    expect(parseCoinTag('r1')).toBeNull();
    expect(parseCoinTag('r2')).toBeNull();
    expect(parseCoinTag('r3')).toBeNull();
    expect(parseCoinTag('cycle:主升')).toEqual({
      raw: 'cycle:主升', kind: 'cycle', label: '主升', title: '上涨周期 · 主升',
    });
    expect(parseCoinTag('cycle:起涨')).toEqual({
      raw: 'cycle:起涨', kind: 'cycle', label: '起涨', title: '上涨周期 · 起涨',
    });
    expect(parseCoinTag('')).toBeNull();
    expect(parseCoinTag('unknown')).toBeNull();
    expect(parseCoinTags(['cycle:起涨', 'r1', 'r2', 'r3', 'bad'])).toHaveLength(1);

    expect(pickStateDisplay({ state: 'pending', exit_reason: null })).toEqual({ label: '选中', tone: 'cyan' });
    expect(pickStateDisplay({ state: 'holding', exit_reason: null })).toEqual({ label: '拿着', tone: 'green' });
    expect(pickStateDisplay({ state: 'left', exit_reason: 'wrong_buy' })).toEqual({ label: '买错，走', tone: 'red' });
    expect(pickStateDisplay({ state: 'left', exit_reason: 'sell_top_fall' })).toEqual({ label: '卖', tone: 'red' });
    expect(pickStateDisplay({ state: 'left', exit_reason: 'extended' })).toEqual({ label: '卖', tone: 'red' });
    expect(pickStateDisplay({ state: 'left', exit_reason: 'split' })).toEqual({ label: '走', tone: 'muted' });
    expect(pickExitReasonLabel('wrong_buy')).toBe('更像没涨成的');
    expect(pickExitReasonLabel('sell_top_fall')).toBe('更像到顶或下跌的');
    expect(pickExitReasonLabel('split')).toBe('说法不一');

    expect(formatPickPct(6.4)).toBe('+6.4%');
    expect(formatPickPct(-2.1)).toBe('−2.1%');
    expect(formatPickPct(null)).toBe('—');
    expect(formatPickDuration('2026-12-15T11:25:00Z', Date.parse('2026-12-15T14:35:00Z'))).toBe('3 小时 10 分');
    expect(formatPickDuration('2026-12-15T13:45:00Z', Date.parse('2026-12-15T14:35:00Z'))).toBe('50 分钟');
    expect(formatMonthDay('2026-11-30T12:00:00Z')).toBe('11-30');
    expect(pipVisualTone('rise')).toBe('rise');
    expect(pipVisualTone('top')).toBe('top-fall');
    expect(pipVisualTone('fall')).toBe('top-fall');
    expect(pipVisualTone('failed')).toBe('grey');
    expect(pipVisualTone('normal')).toBe('grey');
    expect(summarizePips(['rise', 'rise', 'top', 'failed', 'normal'])).toBe(
      '最像 5 段：2 段接着涨，2 段没成或平常，1 段到顶或下跌',
    );
    expect(nearMissPips({ symbol: 'ME-USDT-SWAP', n_rise: 5, closeness: 0.9, missing: '只有 5 段' })).toHaveLength(9);
    expect(neighbourClassDisplay('rise')).toEqual({ label: '接着涨', tone: 'up' });
    expect(neighbourClassDisplay('top')).toEqual({ label: '快到顶', tone: 'down' });
    expect(neighbourClassDisplay('fall')).toEqual({ label: '已在跌', tone: 'down' });
    expect(neighbourClassDisplay('failed')).toEqual({ label: '没成', tone: 'muted' });
    expect(neighbourClassDisplay('normal')).toEqual({ label: '平常', tone: 'muted' });
  });

  it('translates live pick missing codes into plain Chinese and collapses matching ratios', () => {
    expect(formatPickMissing([])).toEqual([]);
    expect(formatPickMissing(null)).toEqual([]);
    expect(formatPickMissing(['spot'])).toEqual(['没有现货']);
    expect(formatPickMissing(['basis'])).toEqual(['最新一根没有基差']);
    expect(formatPickMissing(['account_ls:1bars'])).toEqual(['账户多空比最近 1 根还没公布']);
    expect(formatPickMissing(['top_account_ls:2bars'])).toEqual(['大户账户多空比最近 2 根还没公布']);
    expect(formatPickMissing(['top_position_ls:3bars'])).toEqual(['大户持仓多空比最近 3 根还没公布']);
    expect(
      formatPickMissing(['account_ls:1bars', 'top_account_ls:1bars', 'top_position_ls:1bars']),
    ).toEqual(['三种多空比最近 1 根还没公布']);
    expect(
      formatPickMissing([
        'spot',
        'account_ls:2bars',
        'top_account_ls:2bars',
        'top_position_ls:2bars',
        'basis',
      ]),
    ).toEqual(['没有现货', '三种多空比最近 2 根还没公布', '最新一根没有基差']);
    expect(
      formatPickMissing(['account_ls:1bars', 'top_account_ls:2bars', 'top_position_ls:1bars']),
    ).toEqual([
      '账户多空比最近 1 根还没公布',
      '大户账户多空比最近 2 根还没公布',
      '大户持仓多空比最近 1 根还没公布',
    ]);
    expect(formatPickMissing(['account_ls:1bars', 'top_account_ls:1bars'])).toEqual([
      '账户多空比最近 1 根还没公布',
      '大户账户多空比最近 1 根还没公布',
    ]);
    expect(formatPickMissing(['spot', 'unknown_field:x', 'account_ls:bad'])).toEqual([
      '没有现货',
      'unknown_field:x',
      'account_ls:bad',
    ]);
  });
});
