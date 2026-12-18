// @vitest-environment jsdom
import { cleanup, fireEvent, render, screen, waitFor, within } from '@testing-library/react';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import MockAdapter from 'axios-mock-adapter';
import { MemoryRouter } from 'react-router-dom';
import { afterEach, beforeEach, expect, it, vi } from 'vitest';
import type {
  CaseSignalsSummaryResponse,
  PaperShortSummaryResponse,
  PicksHistoryResponse,
} from '../types';
import { authHttp } from '../auth';
import Picks from './Picks';

const history14: PicksHistoryResponse = {
  days: 14,
  summary: {
    all: {
      n: 4,
      n_24h: 2,
      hit_rate_24h: 0.5,
      avg_ret_24h: 0.032,
      avg_excess_24h: 0.025,
      tp10: 1,
      sl5: 1,
      both: 0,
      none: 0,
      censored: 1,
    },
    long: {
      n: 2,
      n_24h: 1,
      hit_rate_24h: 1.0,
      avg_ret_24h: 0.128,
      avg_excess_24h: 0.107,
      tp10: 1,
      sl5: 0,
      both: 0,
      none: 0,
      censored: 1,
    },
    short: {
      n: 2,
      n_24h: 1,
      hit_rate_24h: 0.0,
      avg_ret_24h: -0.064,
      avg_excess_24h: -0.057,
      tp10: 0,
      sl5: 1,
      both: 0,
      none: 0,
      censored: 0,
    },
  },
  picks: [
    {
      id: 1,
      symbol: 'STRK-USDT-SWAP',
      direction: 'long',
      picked_at: '2026-12-14T08:35:20Z',
      rules_version: 'r1',
      rank: 2,
      score: 0.75,
      rule_reasons: ['上涨模型第2名', '红灯未亮'],
      ai_reason: '放量突破整理区间，大户持仓偏多。',
      ai_status: 'ok',
      price_at_pick: 0.542,
      entry_price: 0.544,
      ret_1h: 0.031,
      ret_4h: 0.068,
      ret_24h: 0.128,
      alt_ret_24h: 0.021,
      excess_24h: 0.107,
      mfe_24h: 0.162,
      mae_24h: -0.018,
      first_touch: 'tp10',
      censored: false,
    },
    {
      id: 2,
      symbol: 'INIT-USDT-SWAP',
      direction: 'short',
      picked_at: '2026-12-13T16:05:20Z',
      rules_version: 'r1',
      rank: 1,
      score: 0.38,
      rule_reasons: ['已过顶 −38%', '非拥挤'],
      ai_reason: '高点回落后反抽较快，触发止损观察。',
      ai_status: 'ok',
      price_at_pick: 0.438,
      entry_price: 0.436,
      ret_1h: -0.021,
      ret_4h: -0.056,
      ret_24h: -0.064,
      alt_ret_24h: -0.007,
      excess_24h: -0.057,
      mfe_24h: 0.014,
      mae_24h: -0.081,
      first_touch: 'sl5',
      censored: false,
    },
    {
      id: 3,
      symbol: 'ZETA-USDT-SWAP',
      direction: 'long',
      picked_at: '2026-12-12T04:20:20Z',
      rules_version: 'r1',
      rank: 6,
      score: 0.63,
      rule_reasons: ['上涨模型第6名'],
      ai_reason: null,
      ai_status: 'skipped',
      price_at_pick: 0.495,
      entry_price: 0.497,
      ret_1h: 0.009,
      ret_4h: null,
      ret_24h: null,
      alt_ret_24h: null,
      excess_24h: null,
      mfe_24h: null,
      mae_24h: null,
      first_touch: null,
      censored: true,
    },
    {
      id: 4,
      symbol: 'BTW-USDT-SWAP',
      direction: 'short',
      picked_at: '2026-12-15T14:20:20Z',
      rules_version: 'r1',
      rank: 3,
      score: 0.29,
      rule_reasons: ['已过顶 −29%'],
      ai_reason: null,
      ai_status: 'pending',
      price_at_pick: 0.478,
      entry_price: null,
      ret_1h: null,
      ret_4h: null,
      ret_24h: null,
      alt_ret_24h: null,
      excess_24h: null,
      mfe_24h: null,
      mae_24h: null,
      first_touch: null,
      censored: false,
    },
  ],
};

const history7: PicksHistoryResponse = {
  ...history14,
  days: 7,
  summary: {
    ...history14.summary,
    all: { ...history14.summary.all, n: 1, n_24h: 1, tp10: 1, sl5: 0, censored: 0 },
  },
  picks: [history14.picks[0]],
};

const historyH1: PicksHistoryResponse = {
  days: 14,
  summary: {
    all: {
      n: 1,
      n_24h: 1,
      hit_rate_24h: 1.0,
      avg_ret_24h: 0.118,
      avg_excess_24h: 0.099,
      tp10: 1,
      sl5: 0,
      both: 0,
      none: 0,
      censored: 0,
    },
    long: {
      n: 1,
      n_24h: 1,
      hit_rate_24h: 1.0,
      avg_ret_24h: 0.118,
      avg_excess_24h: 0.099,
      tp10: 1,
      sl5: 0,
      both: 0,
      none: 0,
      censored: 0,
    },
    short: {
      n: 0,
      n_24h: 0,
      hit_rate_24h: null,
      avg_ret_24h: null,
      avg_excess_24h: null,
      tp10: 0,
      sl5: 0,
      both: 0,
      none: 0,
      censored: 0,
    },
  },
  picks: [
    {
      id: 201,
      symbol: 'MEME-USDT-SWAP',
      direction: 'long',
      picked_at: '2026-12-15T12:05:20Z',
      rules_version: 'h1-funding',
      rank: 1,
      score: 0.0025,
      rule_reasons: ['资金费 −0.25%', '周期内未过顶'],
      ai_reason: null,
      ai_status: 'skipped',
      price_at_pick: 0.000371,
      entry_price: 0.000372,
      ret_1h: 0.041,
      ret_4h: 0.062,
      ret_24h: 0.118,
      alt_ret_24h: 0.019,
      excess_24h: 0.099,
      mfe_24h: 0.146,
      mae_24h: -0.016,
      first_touch: 'tp10',
      censored: false,
    },
  ],
};

const historyH2: PicksHistoryResponse = {
  ...historyH1,
  picks: [
    {
      ...historyH1.picks[0],
      id: 301,
      symbol: 'SQUEEZE-USDT-SWAP',
      rules_version: 'h2-squeeze',
      score: 41.0,
      rule_reasons: ['逼空中', '拉升期资金费 −41 bps'],
    },
  ],
};

const historyH3: PicksHistoryResponse = {
  ...historyH1,
  picks: [
    {
      ...historyH1.picks[0],
      id: 401,
      symbol: 'BICO-USDT-SWAP',
      rules_version: 'h3-bico',
      score: 0.0011,
      rule_reasons: ['BICO逼空型', '近高点', '资金费 −0.11%', '散户多空比 0.68'],
    },
  ],
};

const historyS1: PicksHistoryResponse = {
  ...historyH1,
  picks: [
    {
      ...historyH1.picks[0],
      id: 501,
      symbol: 'SLOW-USDT-SWAP',
      rules_version: 's1-slow',
      score: 41.0,
      rule_reasons: ['慢逼空(BICO型)', '拉升期资金费 −41 bps', '持仓 +104%'],
    },
  ],
};

const historyS3: PicksHistoryResponse = {
  ...historyH1,
  picks: [
    {
      ...historyH1.picks[0],
      id: 601,
      symbol: 'CTRL-USDT-SWAP',
      rules_version: 's3-retail-long',
      score: 28.0,
      rule_reasons: ['负费率对照', '拉升期资金费 −28 bps', '散户最低 1.18'],
    },
  ],
};

let mock: MockAdapter;
let isPhone = false;

const paperShortFixture: PaperShortSummaryResponse = {
  review_date: '2027-01-25',
  min_n: 30,
  groups: [
    {
      key: 't4',
      label: 'T4 多头拥挤 (主)',
      n: 6,
      win_rate: 4 / 6,
      mean_net: 0.038,
      mean_excess: 0.041,
      censored: 0,
      skipped: 0,
      pending: 2,
      sample_insufficient: true,
      badge: '样本不足',
    },
    {
      key: 't2_e1a',
      label: 'T2 空头拥挤 (对照 · E1a)',
      n: 4,
      win_rate: 0.5,
      mean_net: 0.015,
      mean_excess: 0.011,
      censored: 1,
      skipped: 0,
      pending: 1,
      sample_insufficient: true,
      badge: '样本不足',
    },
    {
      key: 't2_e1b',
      label: 'T2 空头拥挤 (对照 · E1b)',
      n: 32,
      win_rate: 0.625,
      mean_net: 0.024,
      mean_excess: 0.02,
      censored: 0,
      skipped: 0,
      pending: 0,
      sample_insufficient: false,
      badge: null,
    },
  ],
};

const slotJournalFixture = {
  review_date: '2027-01-25',
  min_n: 30,
  x2: {
    n: 8,
    win_rate: 0.625,
    mean_net: 0.044,
    mean_alt_net: 0.009,
    mean_excess: 0.035,
    sl_count: 1,
    top_exit_count: 5,
    time_count: 2,
    censored: 1,
    pending: 2,
    sample_insufficient: true,
    badge: '样本不足',
    baseline_label: '同小时山寨基准（−10%止损/48h，无见顶离场）',
  },
  legacy_24h: {
    n: 22,
    n_24h: 18,
    hit_rate_24h: 0.556,
    avg_ret_24h: 0.031,
    avg_excess_24h: 0.019,
    tp10: 7,
    sl5: 4,
    both: 1,
    none: 6,
    censored: 1,
  },
};

const caseSignalsFixture: CaseSignalsSummaryResponse = {
  review_date: '2027-01-25',
  min_n: 30,
  k: 15,
  min_pool_cycles: 30,
  long: {
    side: 'long',
    scored_n: 64,
    fires_n: 12,
    live_1m: {
      matured_fires_n: 4,
      win_rate: 0.75,
      mean_net: 0.042,
      mean_excess: 0.031,
      sample_insufficient: true,
      badge: '样本不足',
    },
    hourly_backfill: {
      matured_fires_n: 38,
      win_rate: 0.658,
      mean_net: 0.029,
      mean_excess: 0.022,
      sample_insufficient: false,
      badge: null,
    },
  },
  short: {
    side: 'short',
    scored_n: 52,
    fires_n: 11,
    live_1m: {
      matured_fires_n: 3,
      win_rate: 0.667,
      mean_net: 0.036,
      mean_excess: 0.028,
      sample_insufficient: true,
      badge: '样本不足',
    },
    hourly_backfill: {
      matured_fires_n: 34,
      win_rate: 0.647,
      mean_net: 0.031,
      mean_excess: 0.024,
      sample_insufficient: false,
      badge: null,
    },
  },
};

beforeEach(() => {
  isPhone = false;
  Object.defineProperty(window, 'matchMedia', {
    writable: true,
    value: vi.fn().mockImplementation((query: string) => ({
      matches: query.includes('max-width: 760px') ? isPhone : false,
      addEventListener: vi.fn(),
      removeEventListener: vi.fn(),
    })),
  });
  mock = new MockAdapter(authHttp);
  mock.onGet('/api/picks/slots').reply(200, {
    generated_at: '2026-12-17T08:00:00Z',
    updated_at: '2026-12-17T07:59:30Z',
    max_slots: 8,
    max_short: 4,
    sample_n: { long: 8, short: 0 },
    slots: [
      {
        slot_index: 1,
        symbol: 'SLOTL-USDT-SWAP',
        direction: 'long',
        source: 'feature',
        rule_tier: 1,
        rule_sources: ['s1_slow'],
        rule_tags: ['S1 慢逼空'],
        strength: 1.2,
        badge: '观察中 · 样本不足',
        sample_n: 8,
        entered_at: '2026-12-17T07:30:00Z',
        price_at_enter: 0.54,
        current_price: 0.56,
        ret_since_entry: 0.037,
        jev_chosen: false,
        jev_prob: null,
        jev_tp_prob: null,
      },
      {
        slot_index: 2,
        symbol: 'SLOTS-USDT-SWAP',
        direction: 'short',
        source: 'both',
        rule_tier: 1,
        rule_sources: ['t4_long_crowd'],
        rule_tags: ['T4 多头拥挤回落'],
        strength: 0.06,
        badge: '观察中 · 样本不足',
        sample_n: 0,
        entered_at: '2026-12-17T07:40:00Z',
        price_at_enter: 0.44,
        current_price: 0.42,
        ret_since_entry: 0.0455,
        ref_high: 0.47,
        stop_price: 0.47,
        jev_chosen: false,
        jev_prob: null,
        jev_tp_prob: null,
      },
    ],
    jev: {
      configured: false,
      status: 'no_key',
      decided_at: null,
      model_id: null,
      picks: [],
      scoreboard: {
        n: 0,
        tp10: 0,
        hit_rate: null,
        avg_ret_24h: null,
        gate_hit_rate: 0.38,
        gate_min_n: 30,
        gate_passed: false,
        random_n: 0,
        random_hit_rate: null,
        random_avg_ret_24h: null,
        rule_top2_n: 0,
        rule_top2_hit_rate: null,
        rule_top2_avg_ret_24h: null,
        v3: {
          schema_version: 'jev-v3',
          min_n: 30,
          min_days: 10,
          long: {
            jev: { n: 5, raw_n: 42, days: 4, wins: 3, win_rate: 0.6, mean_net: 0.032, mean_alt_net: 0.005, mean_excess: 0.027, censored: 0, skipped: 0, sample_insufficient: true, badge: '样本不足' },
            rule_top2: { n: 8, raw_n: 64, days: 5, wins: 5, win_rate: 0.625, mean_net: 0.028, mean_alt_net: 0.006, mean_excess: 0.022, censored: 0, skipped: 0, sample_insufficient: true, badge: '样本不足' },
            random2: { n: 8, raw_n: 55, days: 5, wins: 4, win_rate: 0.5, mean_net: 0.004, mean_alt_net: 0.006, mean_excess: -0.002, censored: 0, skipped: 0, sample_insufficient: true, badge: '样本不足' },
          },
          short: {
            jev: { n: 3, raw_n: 19, days: 2, wins: 2, win_rate: 2 / 3, mean_net: 0.025, mean_alt_net: -0.005, mean_excess: 0.03, censored: 0, skipped: 0, sample_insufficient: true, badge: '样本不足' },
            rule_top2: { n: 4, raw_n: 28, days: 3, wins: 3, win_rate: 0.75, mean_net: 0.041, mean_alt_net: -0.004, mean_excess: 0.045, censored: 0, skipped: 0, sample_insufficient: true, badge: '样本不足' },
            random2: { n: 4, raw_n: 24, days: 3, wins: 2, win_rate: 0.5, mean_net: 0.002, mean_alt_net: -0.004, mean_excess: 0.006, censored: 0, skipped: 0, sample_insufficient: true, badge: '样本不足' },
            t4_both: { n: 2, raw_n: 14, days: 2, wins: 2, win_rate: 1.0, mean_net: 0.065, mean_alt_net: -0.003, mean_excess: 0.068, censored: 0, skipped: 0, sample_insufficient: true, badge: '样本不足' },
          },
        },
      },
    },
  });
  mock.onGet('/api/picks/paper-short').reply(200, paperShortFixture);
  mock.onGet('/api/picks/slot-journal').reply(200, slotJournalFixture);
  mock.onGet('/api/picks/case-signals').reply(200, caseSignalsFixture);
  mock.onGet('/api/picks/history').reply(config => {
    const days = Number(config.params?.days ?? 14);
    const track = String(config.params?.track ?? 'r1');
    if (track === 's1-slow') return [200, { ...historyS1, days }];
    if (track === 's3-retail-long') return [200, { ...historyS3, days }];
    if (track === 'h1-funding') return [200, { ...historyH1, days }];
    if (track === 'h2-squeeze') return [200, { ...historyH2, days }];
    if (track === 'h3-bico') return [200, { ...historyH3, days }];
    if (days === 7) return [200, history7];
    return [200, { ...history14, days }];
  });
});

afterEach(() => {
  cleanup();
  mock.restore();
});

function renderPicks(initialEntry = '/picks') {
  const client = new QueryClient({ defaultOptions: { queries: { retry: false } } });
  return render(
    <QueryClientProvider client={client}>
      <MemoryRouter initialEntries={[initialEntry]}>
        <Picks />
      </MemoryRouter>
    </QueryClientProvider>,
  );
}

it('renders summary cards, gross-return note, deterministic UTC table, signs, nulls, and censored badge', async () => {
  renderPicks();

  expect(screen.getByRole('heading', { level: 1, name: '选币记录' })).toBeTruthy();
  expect(
    screen.getByText('收益为毛收益（不含手续费和资金费）；入场价 = 选出后下一分钟的最终收盘价。'),
  ).toBeTruthy();

  const allCard = screen.getByRole('article', { name: '统计 · 全部' });
  expect(await within(allCard).findByText('50.0%')).toBeTruthy();
  expect(within(allCard).getByText('+3.2%')).toBeTruthy();
  expect(within(allCard).getByText('+2.5%')).toBeTruthy();
  expect(within(allCard).getByText('tp10 1')).toBeTruthy();
  expect(within(allCard).getByText('sl5 1')).toBeTruthy();
  expect(within(allCard).getByText('both 0')).toBeTruthy();
  expect(within(allCard).getByText('none 0')).toBeTruthy();

  const longCard = screen.getByRole('article', { name: '统计 · 做多' });
  expect(within(longCard).getByText('上涨模型已停用 · 2026-12-17')).toBeTruthy();
  expect(within(longCard).getByText('100.0%')).toBeTruthy();
  expect(within(longCard).getByText('+12.8%')).toBeTruthy();

  const shortCard = screen.getByRole('article', { name: '统计 · 做空' });
  expect(within(shortCard).getByText('0.0%')).toBeTruthy();
  expect(within(shortCard).getByText('−6.4%')).toBeTruthy();

  const table = screen.getByRole('table', { name: '选币历史记录' });
  const rows = within(table).getAllByRole('row').slice(1);
  expect(rows).toHaveLength(4);

  // Row 1: STRK long with UTC timestamp, positive green returns, tp10
  expect(within(rows[0]).getByText('12-14 08:35')).toBeTruthy();
  expect(within(rows[0]).getByRole('link', { name: 'STRK' }).getAttribute('href')).toBe(
    '/markets/STRK-USDT-SWAP',
  );
  expect(within(rows[0]).getByText('多')).toBeTruthy();
  expect(within(rows[0]).getByText('上涨模型第2名')).toBeTruthy();
  const ret24Pos = within(rows[0]).getByText('+12.8%');
  expect(ret24Pos.className).toContain('dn-up');
  expect(within(rows[0]).getByText('tp10').className).toContain('dn-up');

  // Row 2: INIT short with negative red returns and sl5
  expect(within(rows[1]).getByText('12-13 16:05')).toBeTruthy();
  expect(within(rows[1]).getByText('空')).toBeTruthy();
  expect(within(rows[1]).getByText('−6.4%').className).toContain('dn-down');
  expect(within(rows[1]).getByText('sl5').className).toContain('dn-down');

  // Row 3: ZETA censored -> explicitly displays 数据不足
  expect(within(rows[2]).getByText('12-12 04:20')).toBeTruthy();
  expect(within(rows[2]).getByText('数据不足')).toBeTruthy();

  // Row 4: BTW pending entry_price & returns -> displays — and 生成中…
  expect(within(rows[3]).getByText('12-15 14:20')).toBeTruthy();
  expect(within(rows[3]).getByText('生成中…')).toBeTruthy();
  expect(within(rows[3]).getAllByText('—').length).toBeGreaterThanOrEqual(6);
});

it('switches between 7, 14, and 30 days and refetches history', async () => {
  renderPicks();
  const table = await screen.findByRole('table', { name: '选币历史记录' });
  expect(within(table).getAllByRole('row')).toHaveLength(5);

  fireEvent.click(screen.getByRole('radio', { name: '7 天' }));
  await waitFor(() => {
    expect(
      mock.history.get.some(
        req => req.url === '/api/picks/history' && req.params?.days === 7,
      ),
    ).toBe(true);
  });
  await waitFor(() => {
    expect(within(screen.getByRole('table', { name: '选币历史记录' })).getAllByRole('row')).toHaveLength(2);
  });

  fireEvent.click(screen.getByRole('radio', { name: '30 天' }));
  await waitFor(() => {
    expect(
      mock.history.get.some(
        req => req.url === '/api/picks/history' && req.params?.days === 30,
      ),
    ).toBe(true);
  });
});

it('renders cards list instead of table on phone viewport (<= 760px) and handles error/empty states', async () => {
  isPhone = true;
  const view = renderPicks();
  await screen.findByText('STRK');
  expect(screen.queryByRole('table')).toBeNull();
  expect(view.container.querySelectorAll('.pk-card')).toHaveLength(4);
  expect(screen.getAllByText('数据不足').length).toBeGreaterThanOrEqual(1);

  cleanup();
  isPhone = false;
  mock.onGet('/api/picks/history').reply(503, { detail: 'unavailable' });
  renderPicks();
  const alerts = await screen.findAllByRole('alert');
  expect(alerts.some(el => el.textContent?.includes('选币记录加载失败'))).toBe(true);
});

it('switches between r1 and hypothesis tracks, syncs ?track=, and displays active vs stopped notes', async () => {
  renderPicks();
  const trackGroup = screen.getByRole('radiogroup', { name: '规则轨道' });
  const trackRadios = within(trackGroup).getAllByRole('radio');
  expect(trackRadios.map(el => el.textContent)).toEqual([
    '正式规则 r1 · 已停用 · 2026-12-18',
    '假设 · 慢逼空(BICO型) · 已停用 · 2026-12-18',
    '假设 · 负费率对照（非散户逼空） · 已停用 · 2026-12-18',
    '假设 · 逼空 · 已停用（并入 S1/S3）',
    '假设 · BICO逼空型 · 已停用（并入 S1/S3）',
    '假设 · 负资金费（已停用）',
  ]);
  expect(within(trackGroup).getByRole('radio', { name: '正式规则 r1 · 已停用 · 2026-12-18', checked: true })).toBeTruthy();
  expect(screen.getByText(/已停用 · 2026-12-18（已由统一 8 槽位/)).toBeTruthy();
  await screen.findByText('STRK');

  // Retired s1-slow track shows 2026-12-18 stopped note and muted 假设 chip.
  fireEvent.click(within(trackGroup).getByRole('radio', { name: '假设 · 慢逼空(BICO型) · 已停用 · 2026-12-18' }));
  await waitFor(() => {
    expect(
      mock.history.get.some(
        req => req.url === '/api/picks/history' && req.params?.track === 's1-slow',
      ),
    ).toBe(true);
  });
  expect(
    await screen.findByText('已停用 · 2026-12-18（已由统一 8 槽位 / 纸面做空 / 案例相似替代）；保留历史记录供查看'),
  ).toBeTruthy();
  expect(screen.queryByText('上涨模型已停用 · 2026-12-17')).toBeNull();
  const table = await screen.findByRole('table', { name: '选币历史记录' });
  expect(within(table).getByText('SLOW')).toBeTruthy();
  expect(within(table).getByText('假设')).toBeTruthy();
  expect(within(table).getByText('慢逼空(BICO型)')).toBeTruthy();

  // Stopped h2-squeeze track stays readable with merged stopped note.
  fireEvent.click(within(trackGroup).getByRole('radio', { name: '假设 · 逼空 · 已停用（并入 S1/S3）' }));
  await waitFor(() => {
    expect(
      mock.history.get.some(
        req => req.url === '/api/picks/history' && req.params?.track === 'h2-squeeze',
      ),
    ).toBe(true);
  });
  expect(
    await screen.findByText('已停用（并入 S1/S3），12-16 停用；保留已有记录供对比'),
  ).toBeTruthy();
  expect(await screen.findByText('SQUEEZE')).toBeTruthy();

  // Stopped h1-funding track keeps its single-indicator stopped note.
  fireEvent.click(within(trackGroup).getByRole('radio', { name: '假设 · 负资金费（已停用）' }));
  expect(
    await screen.findByText('单指标假设，12-16 停用；保留已有记录供对比'),
  ).toBeTruthy();

  // Direct deep-link ?track=s3-retail-long selects s3 immediately.
  cleanup();
  renderPicks('/picks?track=s3-retail-long');
  const s3Group = screen.getByRole('radiogroup', { name: '规则轨道' });
  expect(within(s3Group).getByRole('radio', { name: '假设 · 负费率对照（非散户逼空） · 已停用 · 2026-12-18', checked: true })).toBeTruthy();
  expect(await screen.findByText('CTRL')).toBeTruthy();
  expect(screen.getByText('负费率对照')).toBeTruthy();

  // Unknown ?track= value falls back to r1.
  cleanup();
  renderPicks('/picks?track=unknown');
  const fallbackGroup = screen.getByRole('radiogroup', { name: '规则轨道' });
  expect(within(fallbackGroup).getByRole('radio', { name: '正式规则 r1 · 已停用 · 2026-12-18', checked: true })).toBeTruthy();
});

it('renders read-only 纸面做空观察 card with T4, T2-E1a, T2-E1b groups, sample badge, and review date', async () => {
  renderPicks();
  const card = screen.getByRole('region', { name: '纸面做空观察' });
  expect(await within(card).findByText('T4 多头拥挤 (主)')).toBeTruthy();
  expect(within(card).getByText(/复查 2027-01-25/)).toBeTruthy();

  const t4 = within(card).getByRole('article', { name: '纸面做空 · T4 多头拥挤 (主)' });
  expect(within(t4).getByText('样本不足')).toBeTruthy();
  expect(within(t4).getByText('66.7%')).toBeTruthy();
  expect(within(t4).getByText('+3.8%')).toBeTruthy();
  expect(within(t4).getByText('+4.1%')).toBeTruthy();
  expect(within(t4).getByText('待结 2')).toBeTruthy();

  const t2a = within(card).getByRole('article', { name: '纸面做空 · T2 空头拥挤 (对照 · E1a)' });
  expect(within(t2a).getByText('样本不足')).toBeTruthy();
  expect(within(t2a).getByText('删失 1')).toBeTruthy();

  const t2b = within(card).getByRole('article', { name: '纸面做空 · T2 空头拥挤 (对照 · E1b)' });
  expect(within(t2b).queryByText('样本不足')).toBeNull();
  expect(within(t2b).getByText('62.5%')).toBeTruthy();
});

it('renders 做多槽位日志 card with X2 metrics, baseline label, sample badge, review date, and legacy 24h / TP10·SL5', async () => {
  renderPicks();
  const card = screen.getByRole('region', { name: '做多槽位日志' });
  expect(await within(card).findByText('X2 实盘口径（部署后前瞻）')).toBeTruthy();
  expect(within(card).getByText(/复查 2027-01-25/)).toBeTruthy();

  const x2 = within(card).getByRole('article', { name: '槽位 X2 实盘口径' });
  expect(within(x2).getByText('样本不足')).toBeTruthy();
  expect(within(x2).getByText('62.5%')).toBeTruthy();
  expect(within(x2).getByText('+4.4%')).toBeTruthy();
  expect(within(x2).getByText('+3.5%')).toBeTruthy();
  expect(within(x2).getByText('同小时山寨基准（−10%止损/48h，无见顶离场）')).toBeTruthy();
  expect(within(x2).getByText('见顶离场 5')).toBeTruthy();
  expect(within(x2).getByText('待结 2')).toBeTruthy();

  const legacy = within(card).getByRole('article', { name: '槽位既有 24h 口径' });
  expect(within(legacy).getByText('55.6%')).toBeTruthy();
  expect(within(legacy).getByText('+3.1%')).toBeTruthy();
  expect(within(legacy).getByText('tp10 7')).toBeTruthy();
  expect(within(legacy).getByText('sl5 4')).toBeTruthy();
});

it('renders unified 8-cell live slot board with long/short styling and source chips', async () => {
  renderPicks();
  const board = screen.getByRole('region', { name: '实时进场槽位' });
  expect(await within(board).findByText('S1 慢逼空')).toBeTruthy();
  expect(within(board).getByText('◆ 进场槽位 · 多空共 8 个 · 空最多 4')).toBeTruthy();
  expect(within(board).getByText('多 1 · 空 1 / 8')).toBeTruthy();
  expect(within(board).getByText('T4 多头拥挤回落')).toBeTruthy();
  expect(within(board).getByText('特征')).toBeTruthy();
  expect(within(board).getByText('双确认')).toBeTruthy();
  expect(within(board).getAllByText('空槽')).toHaveLength(6);
  expect(board.querySelectorAll('.pk-sb-cell')).toHaveLength(8);
  const shortLink = within(board).getByRole('link', { name: /SLOTS/ });
  expect(shortLink.getAttribute('href')).toBe('/markets/SLOTS-USDT-SWAP');
  expect(shortLink.className).toContain('is-short');
  const longLink = within(board).getByRole('link', { name: /SLOTL/ });
  expect(longLink.className).toContain('is-long');

  const jevCard = screen.getByRole('region', { name: 'Jev 影子计分板' });
  expect(within(jevCard).getByText('◆ Jev v3 影子计分板 · 多空分列')).toBeTruthy();
  const longCard = within(jevCard).getByRole('article', { name: 'Jev v3 多头计分板' });
  expect(within(longCard).getByText('Jev')).toBeTruthy();
  expect(within(longCard).getByText('规则前 2')).toBeTruthy();
  expect(within(longCard).getByText('随机 2')).toBeTruthy();
  expect(within(longCard).getByText('n=5 · 4 天')).toBeTruthy();
  expect(within(longCard).getByText('去重前 42')).toBeTruthy();
  expect(within(longCard).getByText('去重前 64')).toBeTruthy();
  expect(within(longCard).getAllByText('样本不足')).toHaveLength(3);
  const shortCard = within(jevCard).getByRole('article', { name: 'Jev v3 空头计分板' });
  expect(within(shortCard).getByText('Jev')).toBeTruthy();
  expect(within(shortCard).getByText('规则前 2')).toBeTruthy();
  expect(within(shortCard).getByText('随机 2')).toBeTruthy();
  expect(within(shortCard).getByText('T4 双确认')).toBeTruthy();
  expect(within(shortCard).getByText('n=2 · 2 天')).toBeTruthy();
  expect(within(shortCard).getByText('去重前 14')).toBeTruthy();
  expect(within(shortCard).getAllByText('样本不足')).toHaveLength(4);
});

it('renders 案例相似（影子） card split by side and label_basis with sample badge and review date', async () => {
  renderPicks();
  const card = screen.getByRole('region', { name: '案例相似（影子）' });
  expect(await within(card).findByText('做多 · X2 口径')).toBeTruthy();
  expect(within(card).getByText('做空 · E1a 口径')).toBeTruthy();
  expect(within(card).getByText(/复查 2027-01-25/)).toBeTruthy();

  const longBlock = within(card).getByRole('article', { name: '案例相似 · 做多 · X2 口径' });
  expect(within(longBlock).getByText('已评 64 · 触发 12')).toBeTruthy();
  const longLive = longBlock.querySelector('[data-basis="1m_live"]') as HTMLElement;
  expect(within(longLive).getByText('样本不足')).toBeTruthy();
  expect(within(longLive).getByText('75.0%')).toBeTruthy();
  expect(within(longLive).getByText('+4.2%')).toBeTruthy();
  expect(within(longLive).getByText('+3.1%')).toBeTruthy();
  const longBackfill = longBlock.querySelector('[data-basis="hourly_backfill"]') as HTMLElement;
  expect(within(longBackfill).queryByText('样本不足')).toBeNull();
  expect(within(longBackfill).getByText('65.8%')).toBeTruthy();

  const shortBlock = within(card).getByRole('article', { name: '案例相似 · 做空 · E1a 口径' });
  expect(within(shortBlock).getByText('已评 52 · 触发 11')).toBeTruthy();
  const shortLive = shortBlock.querySelector('[data-basis="1m_live"]') as HTMLElement;
  expect(within(shortLive).getByText('样本不足')).toBeTruthy();
  const shortBackfill = shortBlock.querySelector('[data-basis="hourly_backfill"]') as HTMLElement;
  expect(within(shortBackfill).queryByText('样本不足')).toBeNull();
  expect(within(shortBackfill).getByText('64.7%')).toBeTruthy();
});
