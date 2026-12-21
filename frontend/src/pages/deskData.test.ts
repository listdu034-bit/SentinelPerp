// @vitest-environment jsdom
import { describe, expect, it } from 'vitest';
import {
  botChipState, bpsPercent, buildTickerItems, compactCoins,
  deskLivePositions, deskLiveState, evaluateHintAvoid, feedTime,
  formatAge, formatFreshStartNotice,
  FRESH_START_FULL_HOURS, FRESH_START_PHASE_HOURS, FRESH_START_SHORT_HOURS,
  fundingPercent, heatCellColor, isFreshStartAccumulating,
  lagClock, lagSource, lagTone, layoutStars, mergeLiveCoin, price, resolveCoin, riseTypeLabel,
  signedPercent, squeezeChipMeta, starColorHex, starColorLabel, starRingRadius, starTags,
  topChipMeta, topTypeLabel,
  type DeskData, type FeedItem, type LiveCoinData, type StarCoin,
} from './deskData';
import { linePath } from './DeskChart';
import type { LiveAutoStatusResponse } from '../types';

const makeCoin = (overrides: Partial<StarCoin> = {}): StarCoin => ({
  symbol: 'MEME-USDT-SWAP',
  live_phase: 'rally',
  color_band: 'squeeze',
  vol_x: 4.5,
  rank: null,
  price: 0.00037,
  change_24h: 0.188,
  cycle_rise: 0.25,
  oi_coins_multiple: 2.04,
  ls: 1.37,
  tp: 0.88,
  funding: -0.0025,
  oi: 1_200_000,
  oi_coins: 3_243_243_243,
  squeeze_funding_bps: -41,
  top_watch_at: '2026-12-15T02:01:00Z',
  is_lit: false,
  has_open_cycle: true,
  ...overrides,
});

describe('desk neon data helpers', () => {
  it('maps all 7 live phases explicitly including ended to the outer ring', () => {
    expect(starRingRadius.range).toBe(230);
    expect(starRingRadius.ended).toBe(230);
    expect(starRingRadius.unknown).toBe(230);
    expect(starRingRadius.decline).toBe(190);
    expect(starRingRadius.launch).toBe(145);
    expect(starRingRadius.rally).toBe(100);
    expect(starRingRadius.pullback).toBe(60);
  });

  it('formats funding, bps, returns, lag clock, heat cells, and coins', () => {
    expect(bpsPercent(-41)).toBe('−0.41%');
    expect(bpsPercent(0)).toBe('0.00%');
    expect(fundingPercent(-0.0025, 3)).toBe('−0.250%');
    expect(fundingPercent(0.0001, 3)).toBe('+0.010%');
    expect(signedPercent(0.188, 1)).toBe('+18.8%');
    expect(signedPercent(-0.042, 1)).toBe('−4.2%');
    expect(compactCoins(5_660_000)).toBe('5.66M');
    expect(compactCoins(12_400)).toBe('12.4k');
    expect(price(0.06304056)).toBe('0.0630406');
    expect(lagClock('2026-12-15T14:32:31Z', Date.parse('2026-12-15T14:35:12Z'))).toBe('2:41');
    expect(lagClock(null, Date.parse('2026-12-15T14:35:12Z'))).toBe('—');
    const now = Date.parse('2026-12-15T14:35:00Z');
    expect(lagTone('2026-12-15T14:30:00Z', now)).toBe('');
    expect(lagTone('2026-12-15T14:29:59Z', now)).toBe('dn-counter-amber');
    expect(lagTone('2026-12-15T14:25:00Z', now)).toBe('dn-counter-amber');
    expect(lagTone('2026-12-15T14:24:59Z', now)).toBe('dn-counter-red');
    expect(lagTone(null, now)).toBe('');
    const baseHeader = {
      contracts: 1, latest_final_minute: '2026-12-15T14:27:00Z', open_up_cycles: 0,
      squeeze_count: 0, lit_count: 0, top_watch_24h_count: 0, bot_enabled: false, bot_paused: true,
    };
    expect(lagSource({ ...baseHeader, pipeline: { latest_minute: '2026-12-15T14:33:00Z' } }))
      .toBe('2026-12-15T14:33:00Z');
    expect(lagSource({ ...baseHeader, pipeline: { latest_minute: null } }))
      .toBe('2026-12-15T14:27:00Z');
    expect(lagSource(undefined)).toBeNull();
    expect(heatCellColor(0)).toBe('#0E1822');
    expect(heatCellColor(50)).toMatch(/^rgba\(255,210,63,0\.\d{2}\)$/);
    expect(heatCellColor(2108)).toBe('rgba(255,210,63,1.00)');
    expect(feedTime('2026-12-15T06:30:00Z', Date.parse('2026-12-15T10:00:00Z'))).toBe('14:30');
    expect(feedTime('2026-12-14T06:30:00Z', Date.parse('2026-12-15T10:00:00Z'))).toBe('12-14');
  });

  it('formats bot chip for running, paused, and disarmed states', () => {
    const base = {
      contracts: 10, latest_final_minute: null, open_up_cycles: 0, squeeze_count: 0,
      lit_count: 0, top_watch_24h_count: 0, pipeline: { time: '2026-12-15T00:00:00Z' },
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
    // Legacy payloads without bot_state fall back cleanly.
    expect(botChipState({ ...base, bot_enabled: false, bot_paused: true }))
      .toEqual({ label: '自动交易 已暂停', tone: 'paused', active: false });
    expect(botChipState({ ...base, bot_enabled: true, bot_paused: false }))
      .toEqual({ label: '自动交易 运行中', tone: 'running', active: true });
  });

  it('lays out stars deterministically, caps labels at 16, and prevents label overlaps', () => {
    const stars: StarCoin[] = [
      ...Array.from({ length: 20 }, (_, i) => makeCoin({
        symbol: `HOT${i}-USDT-SWAP`, color_band: i < 10 ? 'squeeze' : 'rally',
        live_phase: i < 10 ? 'rally' : 'launch', vol_x: 20 - i,
      })),
      makeCoin({ symbol: 'DUST-USDT-SWAP', color_band: 'other', live_phase: 'ended', vol_x: null }),
    ];
    const { dust, active } = layoutStars(stars, 'HOT19-USDT-SWAP');
    expect(dust).toHaveLength(1);
    expect(active).toHaveLength(20);
    const dustDist = Math.hypot(dust[0].x - 260, dust[0].y - 260);
    expect(dustDist).toBeGreaterThanOrEqual(218);
    expect(dustDist).toBeLessThanOrEqual(242);
    const labelled = active.filter(pt => pt.showLabel);
    expect(labelled.length).toBeGreaterThan(0);
    expect(labelled.length).toBeLessThanOrEqual(16);
    expect(labelled.some(pt => pt.coin.symbol === 'HOT19-USDT-SWAP')).toBe(true);
    for (let i = 0; i < labelled.length; i++) {
      const a = labelled[i];
      const wa = Math.max(24, a.coin.symbol.replace(/-USDT-SWAP$/, '').length * 7.2 + 6);
      for (const dot of active) {
        const nx = Math.max(a.tx, Math.min(dot.x, a.tx + wa));
        const ny = Math.max(a.ty - 10, Math.min(dot.y, a.ty + 2));
        expect(Math.hypot(dot.x - nx, dot.y - ny)).toBeGreaterThanOrEqual(dot.r + 5);
      }
      for (let j = i + 1; j < labelled.length; j++) {
        const b = labelled[j];
        const wb = Math.max(24, b.coin.symbol.replace(/-USDT-SWAP$/, '').length * 7.2 + 6);
        const horizOverlap = !(a.tx + wa + 5 <= b.tx || b.tx + wb + 5 <= a.tx);
        const vertOverlap = Math.abs(a.ty - b.ty) < 13;
        expect(horizOverlap && vertOverlap).toBe(false);
      }
    }
  });

  it('resolves arbitrary extra_coins symbols and builds ticker items from feed', () => {
    const extra = makeCoin({ symbol: 'OLD-USDT-SWAP', color_band: 'other', squeeze_funding_bps: null });
    const data: DeskData = {
      header: {
        contracts: 1, latest_final_minute: null, open_up_cycles: 1, squeeze_count: 1,
        lit_count: 0, top_watch_24h_count: 0, bot_enabled: false, bot_paused: true,
        pipeline: { time: '2026-12-15T10:00:00Z' },
      },
      default_symbol: 'MEME-USDT-SWAP',
      stars: [makeCoin()],
      extra_coins: { 'OLD-USDT-SWAP': extra },
      feed: Array.from({ length: 15 }, (_, i): FeedItem => ({
        id: `f-${i}`, time: '2026-12-15T10:00:00Z', symbol: 'MEME-USDT-SWAP',
        kind: i === 0 ? 'rocket_blocked' : 'squeeze_on', fact: `fact-${i}`,
      })),
      heat_mode: 'squeeze',
      heat_end: '2026-12-15T09:57:00Z',
      heat: [],
      paper: {
        top_watch: { window_days: 30, n: 0, settled: 0, win: 0, lose: 0, neither: 0, mean_short_return_24h: null },
        rocket: {
          window_days: 60, n: 0, settled: 0, blocked_n: 0,
          mean_x1: null, mean_x2: null, mean_rand_x1: null, mean_rand_x2: null, win_share_x1: null,
        },
      },
    };
    expect(resolveCoin(data, 'OLD-USDT-SWAP')?.symbol).toBe('OLD-USDT-SWAP');
    expect(resolveCoin(data, undefined)?.symbol).toBe('MEME-USDT-SWAP');
    const ticker = buildTickerItems(data.feed);
    expect(ticker).toHaveLength(12);
    expect(ticker[0].text).toContain('已拦截·逼空中');
  });

  it('preserves null gaps in linePath', () => {
    expect(linePath([1, null, 2, 3], index => index * 10, 0, 20)).toBe('M0.0 20.0  M20.0 10.0 L30.0 0.0');
  });

  it('lists all active star tags in priority order and maps avoid colour', () => {
    expect(starColorHex.avoid).toBe('#B794F6');
    expect(starColorLabel.avoid).toBe('别碰');
    expect(starTags(makeCoin({
      color_band: 'avoid',
      hint_avoid: true,
      squeeze_kind: 'fall',
      squeeze_funding_bps: -34,
      top_watch_at: null,
      is_lit: false,
    }))).toEqual(['别碰', '空头拥挤']);
    expect(starTags(makeCoin({
      color_band: 'avoid',
      hint_avoid: true,
      squeeze_kind: null,
      squeeze_funding_bps: null,
      top_watch_at: null,
      is_lit: false,
    }))).toEqual(['别碰']);
    expect(starTags(makeCoin({
      color_band: 'lit',
      is_lit: true,
      squeeze_kind: 'pump',
      squeeze_funding_bps: -25,
      top_watch_at: '2026-12-15T01:00:00Z',
    }))).toEqual(['红灯亮', '逼空中', '见顶观察']);
    expect(starTags(makeCoin({
      color_band: 'squeeze',
      squeeze_kind: 'pump',
      squeeze_type: 's1_slow',
      top_watch_at: null,
    }))).toEqual(['逼空·慢(BICO型)']);
    expect(starTags(makeCoin({
      color_band: 'squeeze_rocket',
      squeeze_kind: 'pump',
      squeeze_type: 's2_rocket',
      top_watch_at: null,
    }))).toEqual(['逼空·火箭']);
    expect(starTags(makeCoin({
      color_band: 'squeeze_s3',
      squeeze_kind: 'pump',
      squeeze_type: 's3_retail_long',
      top_watch_at: null,
    }))).toEqual(['负费率·散户偏多']);
    const rocketChip = squeezeChipMeta('s2_rocket', 1.2, {
      hours_up: 3, rise_pct: 52, oi_chg_pct: 2, ls_min: 0.9, ls_now: 0.95,
      short_liq_usd: 80000, long_liq_usd: 10000,
    });
    expect(rocketChip.title).toBe('逼空·火箭');
    expect(rocketChip.body).toBe('爆空占优 · 涨 +52% · 用时 3h');
    expect(rocketChip.className).toContain('is-rocket');
    expect(rocketChip.tooltip).toContain('用时 3h');
    expect(rocketChip.tooltip).toContain('爆空 $80.0k / 爆多 $10.0k');
    expect(starTags(makeCoin({
      color_band: 'other',
      is_lit: false,
      squeeze_kind: null,
      squeeze_funding_bps: null,
      top_watch_at: null,
    }))).toEqual(['其他合约']);

    // Top types T1-T4 chips, tooltips with prior rise type, and S4 quiet behavior.
    expect(starColorHex.top_signal).toBe('#FF6B4A');
    expect(starColorLabel.top_signal).toBe('见顶形态(T1–T4)');
    expect(riseTypeLabel('s4_build')).toBe('加仓拉升');
    expect(topTypeLabel('t1_blowoff')).toBe('爆空尖顶');
    expect(topTypeLabel('t2_post_short')).toBe('空头拥挤·加仓');
    expect(topTypeLabel('t3_platform')).toBe('高位平台(派发中)');
    expect(topTypeLabel('t4_long_crowd')).toBe('多头拥挤见顶');

    const t1 = topChipMeta(
      't1_blowoff',
      { elapsed_h: 2.5, drawdown_pct: -12.4, vol_ratio: 4.2, short_liq_h_usd: 210000, long_liq_h_usd: 28000 },
      's2_rocket',
      { oi_chg_pct: 6 },
    );
    expect(t1.title).toBe('爆空尖顶');
    expect(t1.className).toContain('is-t1');
    expect(t1.tooltip).toContain('高点量 ×4.2');
    expect(t1.tooltip).toContain('涨法：逼空·火箭（币持仓 +6%）');

    const t2 = topChipMeta(
      't2_post_short',
      { elapsed_h: 5.0, drawdown_pct: -21.0, fall_funding_bps: -18.0, oi_chg_from_h_pct: -3.5 },
      's1_slow',
    );
    expect(t2.title).toBe('空头拥挤·加仓');
    expect(t2.tooltip).toContain('高点后资金费 −0.18%');
    expect(t2.tooltip).toContain('涨法：逼空·慢(BICO型)');

    const t3 = topChipMeta('t3_platform', { elapsed_h: 14, min_low_ratio: 0.92, oi_chg_from_h_pct: -5 }, 's4_build');
    expect(t3.title).toBe('高位平台(派发中)');
    expect(t3.tooltip).toContain('平台最低 92.0%H');
    expect(t3.tooltip).toContain('涨法：加仓拉升');

    const t4 = topChipMeta('t4_long_crowd', { elapsed_h: 2, ls_at_h: 1.45, funding_at_h_bps: 2.0, after_long_liq_usd: 80000, after_short_liq_usd: 10000 });
    expect(t4.title).toBe('多头拥挤见顶');
    expect(t4.tooltip).toContain('高点散户 1.45');
    expect(t4.tooltip).toContain('高点后爆多 $80.0k / 爆空 $10.0k');

    // T1 replaces pump squeeze tag; T2 replaces fall tag; S4 adds no star tag.
    expect(starTags(makeCoin({
      color_band: 'top_signal',
      squeeze_kind: 'pump',
      squeeze_type: 's2_rocket',
      top_type: 't1_blowoff',
      top_watch_at: null,
    }))).toEqual(['爆空尖顶']);
    expect(starTags(makeCoin({
      color_band: 'top_signal',
      squeeze_kind: 'fall',
      top_type: 't2_post_short',
      top_watch_at: null,
    }))).toEqual(['空头拥挤·加仓']);
    expect(starTags(makeCoin({
      color_band: 'rally',
      squeeze_kind: null,
      squeeze_funding_bps: null,
      rise_type: 's4_build',
      top_watch_at: null,
    }))).toEqual(['拉升中']);
  });

  it('formats honest ages and merges live coin values with client-side avoid sync', () => {
    const now = Date.parse('2026-12-15T14:35:12Z');
    expect(formatAge('2026-12-15T14:35:09Z', now)).toBe('3 秒前');
    expect(formatAge('2026-12-15T14:33:00Z', now)).toBe('2 分钟前');
    expect(formatAge('2026-12-15T12:35:12Z', now)).toBe('2 小时前');
    expect(formatAge(null, now)).toBeNull();

    expect(evaluateHintAvoid('ALT-USDT-SWAP', true, -0.0010, 1.2)).toBe(true);
    expect(evaluateHintAvoid('ALT-USDT-SWAP', true, -0.0009, 1.5)).toBe(false);
    expect(evaluateHintAvoid('BTC-USDT-SWAP', true, -0.0020, 1.8)).toBe(false);
    expect(evaluateHintAvoid('ALT-USDT-SWAP', false, -0.0020, 1.8)).toBe(false);

    const base = makeCoin({
      symbol: 'FALL-USDT-SWAP',
      is_lit: false,
      is_past_top: true,
      hint_avoid: false,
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
    };
    const merged = mergeLiveCoin(base, live)!;
    expect(merged.price).toBe(0.94);
    expect(merged.funding).toBe(-0.0015);
    expect(merged.ls).toBe(1.35);
    expect(merged.tp).toBe(0.72);
    expect(merged.oi_coins).toBe(123_456);
    expect(merged.hint_avoid).toBe(true);

    // Mismatched symbol leaves selected coin untouched.
    expect(mergeLiveCoin(base, { ...live, symbol: 'OTHER-USDT-SWAP' })).toBe(base);
  });

  it('formats Binance fresh-start notice and disabled trading bot chip', () => {
    const base = {
      contracts: 512, latest_final_minute: null, open_up_cycles: 0, squeeze_count: 0,
      lit_count: 0, top_watch_24h_count: 0, bot_enabled: false, bot_paused: true,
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
    expect(isFreshStartAccumulating({
      ...base, venue: 'binance', data_since: '2026-12-21T08:42:00Z', history_hours: 4.5,
    }, FRESH_START_SHORT_HOURS)).toBe(true);
    expect(formatFreshStartNotice({
      ...base, venue: 'binance', data_since: '2026-12-21T08:42:00Z', history_hours: 72,
    }, now)).toBe('数据自 12-21 起重新积累 · 72 小时');
    // At 72h: short (<24h) is done, phase (<600h) and venue pill (<720h) still accumulating.
    const h72 = { ...base, venue: 'binance' as const, data_since: '2026-12-21T08:42:00Z', history_hours: 72 };
    expect(isFreshStartAccumulating(h72, FRESH_START_SHORT_HOURS)).toBe(false);
    expect(isFreshStartAccumulating(h72, FRESH_START_PHASE_HOURS)).toBe(true);
    expect(isFreshStartAccumulating(h72, FRESH_START_FULL_HOURS)).toBe(true);
    const h600 = { ...h72, history_hours: 600 };
    expect(isFreshStartAccumulating(h600, FRESH_START_PHASE_HOURS)).toBe(false);
    expect(isFreshStartAccumulating(h600, FRESH_START_FULL_HOURS)).toBe(true);
    expect(isFreshStartAccumulating({ ...h72, history_hours: 720 }, FRESH_START_FULL_HOURS)).toBe(false);
    // After archive history publish (2026-11-05): notice notes missing liq/book before 12-21
    // and accumulating is false for all three thresholds.
    const published = {
      ...base,
      venue: 'binance' as const,
      data_since: '2026-11-05T00:00:00Z',
      history_hours: 1120,
    };
    expect(formatFreshStartNotice(published, now)).toBe('数据自 11-05 起 · 12-21 前无爆仓和盘口数据');
    expect(isFreshStartAccumulating(published, FRESH_START_SHORT_HOURS)).toBe(false);
    expect(isFreshStartAccumulating(published, FRESH_START_PHASE_HOURS)).toBe(false);
    expect(isFreshStartAccumulating(published, FRESH_START_FULL_HOURS)).toBe(false);
    // trading_disabled_reason takes precedence even if bot_state says 'running'.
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
      jev_key_configured: true,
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
        entry_px: 0.3, exit_px: 0.32, sl_px: 0.27, exit_reason: 'signal',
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
});
