// @vitest-environment jsdom
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { cleanup, render, screen, within } from '@testing-library/react';
import MockAdapter from 'axios-mock-adapter';
import { MemoryRouter } from 'react-router-dom';
import { afterEach, beforeEach, expect, it, vi } from 'vitest';
import { authHttp } from '../auth';
import type {
  CaseSignalsSummaryResponse,
  PaperShortSummaryResponse,
  PickSlotItem,
  PickSlotsResponse,
} from '../types';
import Picks from './Picks';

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
      mean_net: 0.042,
      mean_excess: 0.036,
      censored: 0,
      skipped: 0,
      pending: 0,
      sample_insufficient: false,
      badge: null,
    },
  ],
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

function makePoolFixture(): PickSlotsResponse {
  const now = Date.now();
  const rest: PickSlotItem[] = Array.from({ length: 12 }, (_, idx) => {
    const rank = idx + 4;
    return {
      slot_index: rank,
      symbol: `COIN${rank}-USDT-SWAP`,
      direction: 'long',
      source: 'feature',
      case_hint: rank === 4 ? 'unsupport' : null,
      rule_tier: 2,
      rule_sources: ['s4_build'],
      rule_tags: ['S4 加仓拉升·未拥挤'],
      strength: Math.max(0.1, 0.5 - idx * 0.02),
      badge: null,
      sample_n: 36,
      entered_at: new Date(now - (45 + idx * 10) * 60_000).toISOString(),
      price_at_enter: 1.0,
      current_price: 1.03,
      ret_since_entry: 0.03,
      jev_visible: rank <= 12,
      jev_chosen: false,
      jev_prob: null,
      jev_tp_prob: null,
    };
  });
  return {
    generated_at: new Date(now).toISOString(),
    updated_at: new Date(now - 30_000).toISOString(),
    max_slots: null,
    max_short: null,
    jev_pool_cap: 12,
    total_candidates: 15,
    sample_n: { long: 14, short: 1 },
    slots: [
      {
        slot_index: 1,
        symbol: 'SLOTL-USDT-SWAP',
        direction: 'long',
        source: 'feature',
        case_hint: 'support',
        rule_tier: 1,
        rule_sources: ['s1_slow'],
        rule_tags: ['S1 慢逼空'],
        strength: 1.8,
        badge: '观察中 · 样本不足',
        sample_n: 14,
        entered_at: new Date(now - 25 * 60_000).toISOString(),
        price_at_enter: 0.5,
        current_price: 0.52,
        ret_since_entry: 0.04,
        jev_visible: true,
        jev_chosen: true,
        jev_prob: 0.52,
        jev_tp_prob: 0.52,
      },
      {
        slot_index: 2,
        symbol: 'SLOTS-USDT-SWAP',
        direction: 'short',
        source: 'both',
        case_disagree: false,
        rule_tier: 1,
        rule_sources: ['t4_long_crowd'],
        rule_tags: ['T4 多头拥挤回落'],
        strength: 0.07,
        badge: '观察中 · 样本不足',
        sample_n: 0,
        entered_at: new Date(now - 80 * 60_000).toISOString(),
        price_at_enter: 0.85,
        current_price: 0.82,
        ret_since_entry: 0.035,
        ref_high: 0.9,
        stop_price: 0.9,
        jev_visible: true,
        jev_chosen: true,
        jev_prob: 0.44,
        jev_tp_prob: 0.44,
      },
      {
        slot_index: 3,
        symbol: 'DISAG-USDT-SWAP',
        direction: 'short',
        source: 'feature',
        case_disagree: true,
        rule_tier: 1,
        rule_sources: ['t4_long_crowd'],
        rule_tags: ['T4 多头拥挤回落'],
        strength: 0.05,
        badge: null,
        sample_n: 0,
        entered_at: new Date(now - 15 * 60_000).toISOString(),
        price_at_enter: 1.2,
        current_price: 1.18,
        ret_since_entry: 0.017,
        ref_high: 1.28,
        stop_price: 1.28,
        jev_visible: true,
        jev_chosen: false,
        jev_prob: null,
        jev_tp_prob: null,
      },
      ...rest,
    ],
    jev: {
      configured: true,
      status: 'ok',
      decided_at: new Date(now - 60_000).toISOString(),
      model_id: 'jev-latest',
      picks: [
        {
          symbol: 'SLOTL-USDT-SWAP',
          direction: 'long',
          key: 'SLOTL-USDT-SWAP',
          prob: 0.52,
          tp_prob: 0.52,
          confidence: 0.72,
        },
        {
          symbol: 'SLOTS-USDT-SWAP',
          direction: 'short',
          key: 'SLOTS-USDT-SWAP',
          prob: 0.44,
          tp_prob: 0.44,
          confidence: 0.66,
        },
      ],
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
  };
}

let mock: MockAdapter;
let isPhone = false;

beforeEach(() => {
  isPhone = false;
  Object.defineProperty(window, 'matchMedia', {
    writable: true,
    value: vi.fn().mockImplementation((query: string) => ({
      matches: query.includes('760px') ? isPhone : false,
      addEventListener: vi.fn(),
      removeEventListener: vi.fn(),
    })),
  });
  mock = new MockAdapter(authHttp);
  mock.onGet('/api/picks/slots').reply(200, makePoolFixture());
  mock.onGet('/api/picks/paper-short').reply(200, paperShortFixture);
  mock.onGet('/api/picks/case-signals').reply(200, caseSignalsFixture);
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

it('renders uncapped 15-row candidate pool table with Jev top-12 cap, dimmed unseen rows, and zero retired requests', async () => {
  renderPicks();

  expect(screen.getByRole('heading', { level: 1, name: '选币记录' })).toBeTruthy();
  expect(screen.getByText('CANDIDATE POOL · Jev 从全部候选中选 ≤2 个下单')).toBeTruthy();
  expect(screen.queryByRole('radiogroup', { name: '规则轨道' })).toBeNull();
  expect(screen.queryByRole('region', { name: '做多槽位日志' })).toBeNull();

  const pool = screen.getByRole('region', { name: '候选池' });
  expect(await within(pool).findByText('◆ 候选池 · 15 个 · Jev 看前 12')).toBeTruthy();
  expect(within(pool).getByText('多 13 · 空 2 · Jev 选中 2')).toBeTruthy();
  expect(within(pool).queryByText('空槽')).toBeNull();

  const table = within(pool).getByRole('table', { name: '候选池列表' });
  const rows = within(table).getAllByRole('row').slice(1);
  expect(rows).toHaveLength(15);
  expect(table.querySelectorAll('tr.is-beyond-jev')).toHaveLength(3);
  expect(within(table).getAllByText('Jev 未看')).toHaveLength(3);

  // Row 1: SLOTL long, S1, 案例支持, Jev chosen ★ 52%
  expect(within(rows[0]).getByText('#1')).toBeTruthy();
  expect(within(rows[0]).getByRole('link', { name: 'SLOTL' }).getAttribute('href')).toBe(
    '/markets/SLOTL-USDT-SWAP',
  );
  expect(within(rows[0]).getByText('多')).toBeTruthy();
  expect(within(rows[0]).getByText('S1 慢逼空')).toBeTruthy();
  expect(within(rows[0]).getByText('案例支持')).toBeTruthy();
  expect(within(rows[0]).getByText('★ 52%')).toBeTruthy();

  // Row 2: SLOTS short, T4 双确认, stop 0.9000, Jev chosen ★ 44%
  expect(within(rows[1]).getByText('#2')).toBeTruthy();
  expect(within(rows[1]).getByRole('link', { name: 'SLOTS' }).getAttribute('href')).toBe(
    '/markets/SLOTS-USDT-SWAP',
  );
  expect(within(rows[1]).getByText('空')).toBeTruthy();
  expect(within(rows[1]).getByText('双确认')).toBeTruthy();
  expect(within(rows[1]).getByText('0.9')).toBeTruthy();
  expect(within(rows[1]).getByText('★ 44%')).toBeTruthy();

  // Row 3: DISAG short with 案例分歧; Row 4: COIN4 with 案例不支持
  expect(within(rows[2]).getByText('案例分歧')).toBeTruthy();
  expect(within(rows[3]).getByText('案例不支持')).toBeTruthy();

  // Row 13..15 are beyond Jev cap (12) -> dimmed with Jev 未看
  expect(rows[12].className).toContain('is-beyond-jev');
  expect(within(rows[12]).getByText('Jev 未看')).toBeTruthy();

  // Retired endpoints must never be called
  const urls = mock.history.get.map(r => r.url);
  expect(urls).not.toContain('/api/picks/history');
  expect(urls).not.toContain('/api/picks/current');
  expect(urls).not.toContain('/api/picks/slot-journal');
});

it('renders cards on phone viewport (<= 760px) and handles empty and error states', async () => {
  isPhone = true;
  const view = renderPicks();
  const pool = screen.getByRole('region', { name: '候选池' });
  expect(await within(pool).findByText('◆ 候选池 · 15 个 · Jev 看前 12')).toBeTruthy();
  expect(screen.queryByRole('table')).toBeNull();
  expect(view.container.querySelectorAll('.pk-card.pk-pool-card')).toHaveLength(15);
  expect(view.container.querySelectorAll('.pk-card.is-beyond-jev')).toHaveLength(3);

  cleanup();
  isPhone = false;
  mock.onGet('/api/picks/slots').reply(200, {
    ...makePoolFixture(),
    updated_at: null,
    total_candidates: 0,
    slots: [],
  });
  renderPicks();
  const emptyPool = screen.getByRole('region', { name: '候选池' });
  expect(await within(emptyPool).findByText('暂无符合规则的币')).toBeTruthy();
  expect(within(emptyPool).getByText('◆ 候选池 · 0 个 · Jev 看前 12')).toBeTruthy();

  cleanup();
  mock.onGet('/api/picks/slots').reply(503, { detail: 'unavailable' });
  renderPicks();
  const alerts = await screen.findAllByRole('alert');
  expect(alerts.some(el => el.textContent?.includes('候选池加载失败'))).toBe(true);
});

it('keeps Jev v3 scoreboard, 纸面做空观察, and 案例相似（影子） cards intact', async () => {
  renderPicks();

  const jevCard = screen.getByRole('region', { name: 'Jev 影子计分板' });
  expect(within(jevCard).getByText('◆ Jev v3 影子计分板 · 多空分列')).toBeTruthy();
  const longCard = await within(jevCard).findByRole('article', { name: 'Jev v3 多头计分板' });
  expect(within(longCard).getByText('Jev')).toBeTruthy();
  expect(within(longCard).getByText('规则前 2')).toBeTruthy();
  expect(within(longCard).getByText('随机 2')).toBeTruthy();
  expect(within(longCard).getByText('n=5 · 4 天')).toBeTruthy();
  expect(within(longCard).getByText('去重前 42')).toBeTruthy();
  const shortCard = within(jevCard).getByRole('article', { name: 'Jev v3 空头计分板' });
  expect(within(shortCard).getByText('T4 双确认')).toBeTruthy();
  expect(within(shortCard).getByText('n=2 · 2 天')).toBeTruthy();

  const paperShort = screen.getByRole('region', { name: '纸面做空观察' });
  expect(await within(paperShort).findByText('T4 多头拥挤 (主)')).toBeTruthy();
  expect(within(paperShort).queryByText(/8 槽位/)).toBeNull();
  const t4 = within(paperShort).getByRole('article', { name: '纸面做空 · T4 多头拥挤 (主)' });
  expect(within(t4).getByText('66.7%')).toBeTruthy();
  expect(within(t4).getByText('+3.8%')).toBeTruthy();

  const caseCard = screen.getByRole('region', { name: '案例相似（影子）' });
  expect(await within(caseCard).findByText('做多 · X2 口径')).toBeTruthy();
  expect(within(caseCard).getByText('做空 · E1a 口径')).toBeTruthy();
  expect(within(caseCard).getByText(/复查 2027-01-25/)).toBeTruthy();
  expect(within(caseCard).getAllByText('实盘前瞻 (1m_live)')).toHaveLength(2);
  expect(within(caseCard).getAllByText('历史回填 (hourly_backfill)')).toHaveLength(2);
});

it('shows muted 账户无此合约 badge for not_listed candidates on desktop and phone', async () => {
  const base = makePoolFixture();
  const slotsWithUnlisted = base.slots.map((item, idx) =>
    idx === 0
      ? { ...item, symbol: 'MON-USDT-SWAP', jev_chosen: false, jev_visible: false, not_listed: 'live' as const }
      : item,
  );
  mock.onGet('/api/picks/slots').reply(200, { ...base, slots: slotsWithUnlisted });

  isPhone = false;
  renderPicks();
  const pool = screen.getByRole('region', { name: '候选池' });
  const table = await within(pool).findByRole('table', { name: '候选池列表' });
  const rows = within(table).getAllByRole('row').slice(1);
  expect(rows[0].className).toContain('is-beyond-jev');
  expect(within(rows[0]).getByText('账户无此合约')).toBeTruthy();
  expect(within(rows[0]).queryByText('Jev 未看')).toBeNull();
  expect(rows[0].getAttribute('title')).toContain('实盘账户无此合约');

  cleanup();
  isPhone = true;
  renderPicks();
  const phonePool = screen.getByRole('region', { name: '候选池' });
  expect(await within(phonePool).findByText('账户无此合约')).toBeTruthy();
});

it('shows muted 已持仓 badge for held candidates on desktop and phone', async () => {
  const base = makePoolFixture();
  const slotsWithHeld = base.slots.map((item, idx) =>
    idx === 0
      ? { ...item, symbol: 'MON-USDT-SWAP', jev_chosen: false, jev_visible: false, held: true }
      : item,
  );
  mock.onGet('/api/picks/slots').reply(200, { ...base, slots: slotsWithHeld });

  isPhone = false;
  renderPicks();
  const pool = screen.getByRole('region', { name: '候选池' });
  const table = await within(pool).findByRole('table', { name: '候选池列表' });
  const rows = within(table).getAllByRole('row').slice(1);
  expect(rows[0].className).toContain('is-beyond-jev');
  expect(within(rows[0]).getByText('已持仓')).toBeTruthy();
  expect(within(rows[0]).queryByText('Jev 未看')).toBeNull();
  expect(rows[0].getAttribute('title')).toContain('实盘已持仓');

  cleanup();
  isPhone = true;
  renderPicks();
  const phonePool = screen.getByRole('region', { name: '候选池' });
  expect(await within(phonePool).findByText('已持仓')).toBeTruthy();
});

it('shows muted 盘口太薄 badge for thin_book candidates on desktop and phone', async () => {
  const base = makePoolFixture();
  const slotsWithThin = base.slots.map((item, idx) =>
    idx === 0
      ? { ...item, symbol: 'MON-USDT-SWAP', jev_chosen: false, jev_visible: false, thin_book: true }
      : item,
  );
  mock.onGet('/api/picks/slots').reply(200, { ...base, slots: slotsWithThin });

  isPhone = false;
  renderPicks();
  const pool = screen.getByRole('region', { name: '候选池' });
  const table = await within(pool).findByRole('table', { name: '候选池列表' });
  const rows = within(table).getAllByRole('row').slice(1);
  expect(rows[0].className).toContain('is-beyond-jev');
  expect(within(rows[0]).getByText('盘口太薄')).toBeTruthy();
  expect(within(rows[0]).queryByText('Jev 未看')).toBeNull();
  expect(rows[0].getAttribute('title')).toContain('盘口太薄');

  cleanup();
  isPhone = true;
  renderPicks();
  const phonePool = screen.getByRole('region', { name: '候选池' });
  expect(await within(phonePool).findByText('盘口太薄')).toBeTruthy();
});

it('replaces Jev ordering subtitle when trading is disabled on Binance', async () => {
  const base = makePoolFixture();
  mock.onGet('/api/picks/slots').reply(200, {
    ...base,
    venue: 'binance',
    trading_disabled: true,
  });
  renderPicks();
  expect(await screen.findByText('CANDIDATE POOL · 仅供观察 · 交易已停用')).toBeTruthy();
});
