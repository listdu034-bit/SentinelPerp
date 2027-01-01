import { useQuery } from '@tanstack/react-query';
import { Link } from 'react-router-dom';
import { authHttp } from '../auth';
import {
  beijing,
  coin,
  formatMonthDay,
  formatPickMissing,
  formatPickPct,
  neighbourClassDisplay,
  pickStateDisplay,
  type DeskPickDetailResponse,
  type LivePickPath,
  type LivePickSummary,
} from './deskData';

const SVG_WIDTH = 620;
const SVG_HEIGHT = 230;
const PLOT_TOP = 16;
const PLOT_BOTTOM = 198;

export function useDeskPickDetail(pickId: number | null) {
  return useQuery({
    queryKey: ['desk-pick-detail', pickId],
    queryFn: async ({ signal }) =>
      (await authHttp.get<DeskPickDetailResponse>(`/api/desk/picks/${pickId}`, { signal })).data,
    enabled: pickId != null,
    refetchInterval: 60_000,
    refetchIntervalInBackground: false,
    retry: false,
  });
}

function buildSharedPath(
  values: (number | null)[],
  totalPoints: number,
  low: number,
  spread: number,
): string {
  const denom = Math.max(1, totalPoints - 1);
  const yOf = (val: number) =>
    spread === 0
      ? (PLOT_TOP + PLOT_BOTTOM) / 2
      : PLOT_BOTTOM - ((val - low) / spread) * (PLOT_BOTTOM - PLOT_TOP);
  const parts: string[] = [];
  for (let i = 0; i < values.length; i++) {
    const v = values[i];
    if (v == null || !Number.isFinite(v)) continue;
    const x = (i / denom) * SVG_WIDTH;
    const prevValid = i > 0 && values[i - 1] != null && Number.isFinite(values[i - 1]!);
    parts.push(`${prevValid ? 'L' : 'M'}${x.toFixed(1)} ${yOf(v).toFixed(1)}`);
  }
  return parts.join(' ');
}

function OverlaidPathsChart({ path }: { path: LivePickPath | null }) {
  if (!path || (!path.live.length && !path.best.length)) {
    return <p className="dn-empty">暂无叠加走势数据</p>;
  }
  const totalPoints = Math.max(path.live.length, path.best.length, 2);
  const allValid = [...path.live, ...path.best].filter(
    (v): v is number => v != null && Number.isFinite(v),
  );
  if (!allValid.length) {
    return <p className="dn-empty">暂无叠加走势数据</p>;
  }
  const low = Math.min(...allValid);
  const spread = Math.max(...allValid) - low;
  const bestD = buildSharedPath(path.best, totalPoints, low, spread);
  const liveD = buildSharedPath(path.live, totalPoints, low, spread);
  const clampedNow = Math.max(0, Math.min(totalPoints - 1, path.now_index));
  const nowX = (clampedNow / Math.max(1, totalPoints - 1)) * SVG_WIDTH;

  return (
    <div className="dn-pick-chart-wrap">
      <svg
        className="dn-pick-svg"
        viewBox={`0 0 ${SVG_WIDTH} ${SVG_HEIGHT}`}
        role="img"
        aria-label="现在的走势和最像的一段叠在一起"
      >
        <path d={`M0 ${PLOT_BOTTOM + 6}H${SVG_WIDTH}`} stroke="var(--dn-line)" />
        <path
          d={`M${nowX.toFixed(1)} ${PLOT_TOP - 6}V${PLOT_BOTTOM + 6}`}
          stroke="var(--dn-muted)"
          strokeDasharray="3 4"
        />
        {bestD && (
          <path
            d={bestD}
            fill="none"
            stroke="var(--dn-secondary)"
            strokeWidth="1.6"
            strokeDasharray="5 4"
          />
        )}
        {liveD && (
          <path
            d={liveD}
            fill="none"
            stroke="var(--dn-cyan)"
            strokeWidth="2.2"
            strokeLinejoin="round"
          />
        )}
        <text x="0" y={SVG_HEIGHT - 6} fill="var(--dn-secondary)" fontSize="12">
          48 小时前
        </text>
        <text
          x={nowX.toFixed(1)}
          y={SVG_HEIGHT - 6}
          textAnchor="middle"
          fill="var(--dn-secondary)"
          fontSize="12"
        >
          现在
        </text>
        {clampedNow < totalPoints - 2 && (
          <text
            x={SVG_WIDTH}
            y={SVG_HEIGHT - 6}
            textAnchor="end"
            fill="var(--dn-muted)"
            fontSize="12"
          >
            参考后续
          </text>
        )}
      </svg>
      <p className="dn-pick-legend">
        <span className="dn-cyan">━ 现在这个币</span>
        <span>┅ 库里最像的一段，竖线右边是它后来怎么走</span>
      </p>
    </div>
  );
}

export default function DeskPickDetail({
  pickId,
  fallbackPick,
  onClose,
}: {
  pickId: number;
  fallbackPick?: LivePickSummary;
  onClose: () => void;
}) {
  const query = useDeskPickDetail(pickId);
  const detail = query.data;
  const summary = detail?.pick ?? fallbackPick;
  const badge = summary ? pickStateDisplay(summary) : null;
  const symName = summary ? coin(summary.symbol) : `#${pickId}`;
  const missingLabels = detail ? formatPickMissing(detail.pick.missing) : [];

  return (
    <section className="dn-panel dn-pick-detail" aria-label="选币详情">
      <div className="dn-panel-head">
        <h2>
          ◆ {symName} 像库里哪 9 段
          {badge && (
            <span className="dn-panel-head-sub">
              {' '}· {badge.label}
              {summary?.decision_bar ? ` · 选中 ${beijing(summary.decision_bar, true)}` : ''}
            </span>
          )}
        </h2>
        <div className="dn-pick-detail-actions">
          {summary && (
            <Link
              className="dn-pick-detail-link"
              to={`/markets/${encodeURIComponent(summary.symbol)}`}
              aria-label={`查看 ${symName} 详情`}
            >
              查看 {symName} 详情
            </Link>
          )}
          <button
            type="button"
            className="dn-pick-detail-close"
            aria-label="关闭选币详情"
            onClick={onClose}
          >
            ×
          </button>
        </div>
      </div>

      <div className="dn-panel-body dn-pick-detail-body">
        {query.isError ? (
          <p className="dn-empty" role="alert">读取失败</p>
        ) : !detail ? (
          <p className="dn-empty" role="status">加载选币详情…</p>
        ) : (
          <>
            <div className="dn-pick-detail-grid">
              <div className="dn-pick-detail-left">
                <OverlaidPathsChart path={detail.path} />
                <div className="dn-pick-detail-meta">
                  {detail.pick.closeness != null && (
                    <span>距离比 {detail.pick.closeness.toFixed(2)}</span>
                  )}
                  <span>{detail.pick.has_spot ? '有现货' : '没有现货'}</span>
                  {detail.pick.library_version && (
                    <span>库版本 {detail.pick.library_version}</span>
                  )}
                  {missingLabels.length > 0 && (
                    <span className="dn-amber">缺数据：{missingLabels.join('、')}</span>
                  )}
                </div>
              </div>

              <div className="dn-pick-detail-right">
                {detail.neighbours.length === 0 ? (
                  <p className="dn-empty">暂无参考段记录</p>
                ) : (
                  <div className="dn-pick-nine" role="list" aria-label="最像的 9 段参考">
                    {detail.neighbours.map((n, idx) => {
                      const cls = neighbourClassDisplay(n.class);
                      const md = formatMonthDay(n.ref_at);
                      const refTitle = `${coin(n.symbol)}${md ? ` ${md}` : ''}`;
                      const laterPct = n.later?.change_pct;
                      const laterHours = n.later?.hours;
                      const laterTone =
                        laterPct == null ? 'dn-muted' : laterPct > 0 ? 'dn-up' : laterPct < 0 ? 'dn-down' : '';
                      return (
                        <div key={`${n.rank}-${n.symbol}-${idx}`} className="dn-pick-nine-row" role="listitem">
                          <span className="dn-muted">{n.rank ?? idx + 1}</span>
                          <span className="dn-pick-nine-ref">
                            {n.cycle_id != null ? (
                              <Link className="dn-pick-cycle-link" to={`/library/cycles/${n.cycle_id}`}>
                                {refTitle}
                              </Link>
                            ) : (
                              <span>{refTitle}</span>
                            )}
                            {n.leg && <span className="dn-muted"> · {n.leg}</span>}
                          </span>
                          <span className={cls.tone === 'up' ? 'dn-up' : cls.tone === 'down' ? 'dn-down' : 'dn-muted'}>
                            {cls.label}
                          </span>
                          <span className={`dn-pick-nine-later ${laterTone}`}>
                            {formatPickPct(laterPct, 1)}
                            {laterHours != null ? ` / ${laterHours}h` : ''}
                          </span>
                        </div>
                      );
                    })}
                  </div>
                )}

                <div className="dn-pick-pip-key">
                  <span><i className="dn-pip is-rise" aria-hidden="true" />后来接着涨</span>
                  <span><i className="dn-pip is-grey" aria-hidden="true" />拉起来没成或平常</span>
                  <span><i className="dn-pip is-top-fall" aria-hidden="true" />到顶或下跌</span>
                </div>

                {detail.checks.length > 0 && (
                  <p className="dn-pick-checks-note">
                    已跟踪复查 {detail.checks.length} 次 · 最近 {beijing(detail.checks[detail.checks.length - 1].bar_time, true)}
                  </p>
                )}
              </div>
            </div>
          </>
        )}
      </div>
    </section>
  );
}
