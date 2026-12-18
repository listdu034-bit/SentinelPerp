import { useQuery } from '@tanstack/react-query';
import { authHttp } from '../auth';
import type {
  CaseSignalsSummaryResponse,
  CoinPick,
  PaperShortSummaryResponse,
  PickHistoryDays,
  PickTrack,
  PickTrackInfo,
  PicksCurrentResponse,
  PicksHistoryResponse,
  PicksSummary,
  SlotJournalSummaryResponse,
} from '../types';

export const PICK_TRACKS: readonly PickTrackInfo[] = [
  {
    rules_version: 'r1',
    label: '正式规则 r1 · 已停用 · 2026-12-18',
    kind: 'rule',
    active: false,
  },
  {
    rules_version: 's1-slow',
    label: '假设 · 慢逼空(BICO型) · 已停用 · 2026-12-18',
    kind: 'hypothesis',
    active: false,
  },
  {
    rules_version: 's3-retail-long',
    label: '假设 · 负费率对照（非散户逼空） · 已停用 · 2026-12-18',
    kind: 'hypothesis',
    active: false,
  },
  {
    rules_version: 'h2-squeeze',
    label: '假设 · 逼空 · 已停用（并入 S1/S3）',
    kind: 'hypothesis',
    active: false,
  },
  {
    rules_version: 'h3-bico',
    label: '假设 · BICO逼空型 · 已停用（并入 S1/S3）',
    kind: 'hypothesis',
    active: false,
  },
  {
    rules_version: 'h1-funding',
    label: '假设 · 负资金费（已停用）',
    kind: 'hypothesis',
    active: false,
  },
];

export const HYPOTHESIS_NOTE =
  '假设 · 只记录，不参与选币和下单（研究17/22，复查 ~2027-01-15）';

export const STOPPED_RETIRED_NOTE =
  '已停用 · 2026-12-18（已由统一 8 槽位 / 纸面做空 / 案例相似替代）；保留历史记录供查看';

export const STOPPED_H1_NOTE =
  '单指标假设，12-16 停用；保留已有记录供对比';

export const STOPPED_MERGED_NOTE =
  '已停用（并入 S1/S3），12-16 停用；保留已有记录供对比';

export function stoppedTrackNote(track: PickTrack): string {
  if (track === 'h2-squeeze' || track === 'h3-bico') {
    return STOPPED_MERGED_NOTE;
  }
  if (track === 'h1-funding') {
    return STOPPED_H1_NOTE;
  }
  return STOPPED_RETIRED_NOTE;
}

export function parsePickTrack(raw: string | null | undefined): PickTrack {
  if (
    raw === 's1-slow'
    || raw === 's3-retail-long'
    || raw === 'h1-funding'
    || raw === 'h2-squeeze'
    || raw === 'h3-bico'
  ) {
    return raw;
  }
  return 'r1';
}

export function isHypothesisTrack(track: string): boolean {
  return track !== 'r1';
}

export function firstActiveHypothesisTrack(
  tracks?: readonly PickTrackInfo[],
): PickTrack {
  const found = (tracks ?? PICK_TRACKS).find(
    item => item.kind === 'hypothesis' && item.active !== false,
  );
  return found?.rules_version ?? 's1-slow';
}

export const usePicksCurrent = () =>
  useQuery({
    queryKey: ['picks', 'current'],
    queryFn: async ({ signal }) =>
      (await authHttp.get<PicksCurrentResponse>('/api/picks/current', { signal })).data,
    refetchInterval: 30_000,
    refetchIntervalInBackground: false,
    retry: false,
  });

export const usePicksHistory = (days: PickHistoryDays, track: PickTrack = 'r1') =>
  useQuery({
    queryKey: ['picks', 'history', track, days],
    queryFn: async ({ signal }) =>
      (
        await authHttp.get<PicksHistoryResponse>('/api/picks/history', {
          signal,
          params: { days, track },
        })
      ).data,
    refetchInterval: 60_000,
    refetchIntervalInBackground: false,
    retry: false,
  });

export const usePaperShortSummary = () =>
  useQuery({
    queryKey: ['picks', 'paper-short'],
    queryFn: async ({ signal }) =>
      (await authHttp.get<PaperShortSummaryResponse>('/api/picks/paper-short', { signal })).data,
    refetchInterval: 60_000,
    refetchIntervalInBackground: false,
    retry: false,
  });

export const useSlotJournalSummary = () =>
  useQuery({
    queryKey: ['picks', 'slot-journal'],
    queryFn: async ({ signal }) =>
      (await authHttp.get<SlotJournalSummaryResponse>('/api/picks/slot-journal', { signal })).data,
    refetchInterval: 60_000,
    refetchIntervalInBackground: false,
    retry: false,
  });

export const useCaseSignalsSummary = () =>
  useQuery({
    queryKey: ['picks', 'case-signals'],
    queryFn: async ({ signal }) =>
      (await authHttp.get<CaseSignalsSummaryResponse>('/api/picks/case-signals', { signal })).data,
    refetchInterval: 60_000,
    refetchIntervalInBackground: false,
    retry: false,
  });

export const PICK_DAYS_OPTIONS: readonly PickHistoryDays[] = [7, 14, 30];

export const PICKS_NOTE =
  '收益为毛收益（不含手续费和资金费）；入场价 = 选出后下一分钟的最终收盘价。';

export function formatUtcShort(iso: string | null | undefined): string {
  if (!iso) return '—';
  const ms = Date.parse(iso);
  if (Number.isNaN(ms)) return '—';
  const d = new Date(ms);
  const pad = (n: number) => String(n).padStart(2, '0');
  return `${pad(d.getUTCMonth() + 1)}-${pad(d.getUTCDate())} ${pad(d.getUTCHours())}:${pad(d.getUTCMinutes())}`;
}

export function retTone(value: number | null | undefined): string {
  if (value == null) return 'dn-muted';
  if (value > 0) return 'dn-up';
  if (value < 0) return 'dn-down';
  return '';
}

export function hitRatePercent(value: number | null | undefined): string {
  if (value == null) return '—';
  return `${(value * 100).toFixed(1)}%`;
}

export function firstTouchInfo(
  pick: Pick<CoinPick, 'censored' | 'first_touch'>,
): { label: string; className: string } {
  if (pick.censored) return { label: '数据不足', className: 'pk-censored' };
  switch (pick.first_touch) {
    case 'tp10':
      return { label: 'tp10', className: 'dn-up' };
    case 'sl5':
      return { label: 'sl5', className: 'dn-down' };
    case 'both':
      return { label: 'both', className: 'dn-amber' };
    case 'none':
      return { label: 'none', className: 'dn-muted' };
    default:
      return { label: '—', className: 'dn-muted' };
  }
}

export function pickAiText(
  pick: Pick<CoinPick, 'ai_reason' | 'ai_status'>,
): { text: string; muted: boolean } {
  if (pick.ai_reason) return { text: pick.ai_reason, muted: false };
  if (pick.ai_status === 'pending') return { text: '生成中…', muted: true };
  return { text: '—', muted: true };
}

export const EMPTY_SUMMARY: PicksSummary = {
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
};
