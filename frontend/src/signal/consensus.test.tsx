// @vitest-environment jsdom
import { cleanup, fireEvent, render, screen } from '@testing-library/react';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { MemoryRouter } from 'react-router-dom';
import { afterEach, expect, it } from 'vitest';
import { ConsensusPanel, type ConsensusView } from './consensus';

afterEach(cleanup);

const view: ConsensusView = {
  run: {
    id: 'v6', prompt_version: 'consensus-v6', created_at: '2026-12-11T00:00:00Z',
    model: 'fixture', status: 'completed', trigger: 'manual', case_count: 88, skipped: {},
    agreement: {
      long: { launch: [{ name: 'oi6', direction: 'high', share: 0.8, n: 40 }] },
      short: {},
    },
  },
  base: null,
  running: false,
  failure: null,
  new_cases_since_run: 0,
  conditions: [{
    id: 'c1', name: '价仓同升', side: 'long',
    clauses: [{ feature: 'oi6_rank', op: '>=', value: 0.9 }],
    rationale: '价仓同升', support: { count: 62, total: 88, cases: [] },
    stats: {
      n: 72, symbols: 10, up20: 0.2, down20: 0.1, ev: 0.01,
      train: { n: 32, ev: 0.02, excess: 0.01 },
      holdout: { n: 40, ev: 0.005, excess: 0.006 },
    },
    verdict: '优势不显著', enabled: false, unstable: false,
  }],
};

function mount(data: ConsensusView) {
  return render(<QueryClientProvider client={new QueryClient()}>
    <MemoryRouter><ConsensusPanel data={data} pending={false} failed={false} error={null}/></MemoryRouter>
  </QueryClientProvider>);
}

it('renders v6 case support, agreement, and both score segments', () => {
  mount(view);
  expect(screen.getByRole('region', { name: '启动·找做多' })).toBeTruthy();
  expect(screen.getByText('共识', { exact: false, selector: '.cc-support' }).textContent)
    .toBe('共识 62 / 88 个案例（70%）');
  expect(screen.getByText('提取段', { exact: true })).toBeTruthy();
  expect(screen.getByText('检验段', { exact: true })).toBeTruthy();
  expect(screen.getByText('持仓 6h 全市场前 10%')).toBeTruthy();
  expect(screen.getByText('共识用前半段案例提取；能不能交易，看后半段的检验结果。')).toBeTruthy();
  expect(screen.getByText('和同一时刻的其他币比，优势可能只是运气')).toBeTruthy();
  fireEvent.click(screen.getByText('案例共识一览'));
  expect(screen.getByText('持仓 6h · 偏高 · 80% 案例')).toBeTruthy();
  expect(screen.getAllByText('没有明显共识')).toHaveLength(6);
});

it('renders a stored v5 bracket condition with its original label and switch', () => {
  const original = view.conditions[0];
  mount({
    ...view,
    run: { ...view.run!, prompt_version: 'consensus-v5', agreement: undefined },
    conditions: [{
      ...original, clauses: [{ feature: 'oi6', op: '>=', value: 0.2 }],
      stats: { ...original.stats!, train: undefined, holdout: undefined },
      verdict: '可交易', enabled: true,
    }],
  });
  expect(screen.getByRole('region', { name: '起涨前' })).toBeTruthy();
  expect(screen.getByText('持仓 6h ≥ +20%')).toBeTruthy();
  expect(screen.getByRole('switch').getAttribute('aria-checked')).toBe('true');
  expect(screen.queryByText('案例共识一览')).toBeNull();
});

it('shows v7 candidate, selected filter and additional checks', () => {
  const original = view.conditions[0];
  const extra = { feature: 'fund24_rank', op: '<=', value: 0.2 };
  mount({
    ...view,
    run: { ...view.run!, prompt_version: 'consensus-v7', holdout_uses: 3 },
    conditions: [{
      ...original,
      clauses: [...original.clauses, extra],
      filter: { clauses: [extra], tried: 3, kept: 0.41, support: { count: 38, total: 88 }, message: null },
      stats: {
        ...original.stats!,
        checks: { weeks: [{ week: '2026-11-30', n: 15, ev: 0.01 }], stress_ev: 0.002, comparison: { n: 18, ev: 0.004, excess: 0.005 } },
      },
    }],
  });
  expect(screen.getByText(/检验段已用 3 次/)).toBeTruthy();
  expect(screen.getByText('过滤后保留 41% 的触发，覆盖 38 / 88 个案例')).toBeTruthy();
  expect(screen.getByText('资金费 24h 均 全市场后 20%').closest('.cc-filter')).toBeTruthy();
  fireEvent.click(screen.getByText('更多检验'));
  expect(screen.getByRole('table', { name: '每周检验' })).toBeTruthy();
  expect(screen.getByText('统计模型对照')).toBeTruthy();
  expect(screen.getByText('成本提高到 0.6% 时，每笔 +0.20%')).toBeTruthy();
  expect(screen.getAllByRole('switch')).toHaveLength(1);
});
