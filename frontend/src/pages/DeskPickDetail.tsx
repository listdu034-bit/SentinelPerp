import { useQuery } from '@tanstack/react-query';
import { Link } from 'react-router-dom';
import { authHttp } from '../auth';
import {
  beijing,
  coin,
  formatKindValue,
  formatMonthDay,
  formatPayerLabel,
  formatPickMissing,
  formatPickPct,
  pickExitReasonLabel,
  pickKindLabel,
  pickStageLabel,
  pickStateDisplay,
  price,
  retTone,
  v7RouteLabel,
  v7StateLabel,
  v7StoryLabel,
  v7TagLabel,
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
          24 小时前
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
        <span>┅ 匹配周期，竖线右边是它后来怎么走</span>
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
  const pick = detail?.pick ?? fallbackPick;
  const badge = pick ? pickStateDisplay(pick) : null;
  const symName = pick ? coin(pick.symbol) : `#${pickId}`;
  const missingLabels = detail ? formatPickMissing(detail.pick.missing) : [];
  const matchSym = pick?.matched_symbol ?? pick?.top_neighbour?.symbol;
  const matchMd = formatMonthDay(pick?.matched_point_at ?? pick?.top_neighbour?.ref_at);
  const matchCid = pick?.matched_cycle_id ?? pick?.top_neighbour?.cycle_id;
  const matchStage = pickStageLabel(pick?.matched_stage);
  const bVal = pick?.latest_b_value ?? pick?.latest_b_raw;
  const cVal = pick?.latest_c_line;
  const wVal = pick?.latest_w_eff;
  const cwVal = pick?.latest_c_whole;
  const lagVal = pick?.latest_lag_value;
  const tauVal = pick?.latest_lag_tau;
  const lagBehind = pick?.latest_lag_behind_kinds ?? [];
  const lagBehindSet = new Set(lagBehind);
  const lagEkEntries = Object.entries(pick?.latest_lag_e_k ?? {}).filter(
    ([, val]) => val != null,
  );
  const switches = pick?.switch_history ?? [];
  const kinds = pick?.kind_comparisons ?? [];
  const story1h = pick?.story_facts?.window_1h;
  const storySince = pick?.story_facts?.since_entry;

  return (
    <section className="dn-panel dn-pick-detail" aria-label="选币详情">
      <div className="dn-panel-head">
        <h2>
          ◆ {symName} 匹配详情
          {badge && (
            <span className="dn-panel-head-sub">
              {' '}· {badge.label}
              {pick?.decision_bar ? ` · 选中 ${beijing(pick.decision_bar, true)}` : ''}
              {pick?.scan_rank != null ? ` · 本轮 #${pick.scan_rank}` : ''}
            </span>
          )}
        </h2>
        <div className="dn-pick-detail-actions">
          {pick && (
            <Link
              className="dn-pick-detail-link"
              to={`/markets/${encodeURIComponent(pick.symbol)}`}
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
          <div className="dn-pick-detail-grid">
            <div className="dn-pick-detail-left">
              <OverlaidPathsChart path={detail.path} />

              <div className="dn-pick-detail-meta">
                {detail.pick.watch_route && (
                  <span>路线：{v7RouteLabel(detail.pick.watch_route)}</span>
                )}
                {detail.pick.watch_tag && (
                  <span>标签：{v7TagLabel(detail.pick.watch_tag)}</span>
                )}
                {detail.pick.mark_story && (
                  <span>
                    标记 {v7StoryLabel(detail.pick.mark_story)}
                    {detail.pick.buy_story ? ` → 买 ${v7StoryLabel(detail.pick.buy_story)}` : ''}
                  </span>
                )}
                {detail.pick.mark_price != null && (
                  <span>
                    站上 {price(detail.pick.mark_price)} 才确认
                    {detail.pick.mark_low != null ? ` · 跌破 ${price(detail.pick.mark_low)} 就丢掉` : ''}
                    {detail.pick.entry_low != null ? ` · 买入前低点 ${price(detail.pick.entry_low)}` : ''}
                  </span>
                )}
                {detail.pick.latest_v7_state && (
                  <span>
                    状态：{v7StateLabel(detail.pick.latest_v7_state)}
                    {detail.pick.latest_v7_story ? `(${v7StoryLabel(detail.pick.latest_v7_story)})` : ''}
                  </span>
                )}
                {(detail.pick.exit_delay_bars ?? 0) > 0 && (
                  <span className="dn-amber">离场延迟 {detail.pick.exit_delay_bars} 根</span>
                )}
                {detail.pick.closeness != null && (
                  <span>D/T50 {detail.pick.closeness.toFixed(2)}</span>
                )}
                <span>{detail.pick.has_spot ? '有现货 (10类)' : '无现货 (9类)'}</span>
                {detail.pick.library_version && (
                  <span>库 {detail.pick.library_version}</span>
                )}
                {detail.pick.exit_reason && (
                  <span>离场：{pickExitReasonLabel(detail.pick.exit_reason)}</span>
                )}
                {detail.pick.net_return_pct != null && (
                  <span className={retTone(detail.pick.net_return_pct)}>
                    净 {formatPickPct(detail.pick.net_return_pct)}（毛 {formatPickPct(detail.pick.gross_return_pct)} − 0.30% − 资费 {detail.pick.funding_rate_sum?.toFixed(2) ?? '0.00'}%）
                  </span>
                )}
                {missingLabels.length > 0 && (
                  <span className="dn-amber">缺数据：{missingLabels.join('、')}</span>
                )}
              </div>

              {(detail.pick.post_exit_1h_pct != null
                || detail.pick.post_exit_4h_pct != null
                || detail.pick.post_exit_24h_pct != null) && (
                <div className="dn-pick-post-exit">
                  <strong>离场后价格：</strong>
                  <span>1h {formatPickPct(detail.pick.post_exit_1h_pct)}</span>
                  <span>4h {formatPickPct(detail.pick.post_exit_4h_pct)}</span>
                  <span>24h {formatPickPct(detail.pick.post_exit_24h_pct)}</span>
                </div>
              )}

              {(story1h || storySince) && (
                <div className="dn-pick-story-box">
                  <div className="dn-pick-section-lbl">走势事实（仅记录，不作开关）</div>
                  {story1h && (
                    <div className="dn-pick-story-row">
                      <span>近1h：</span>
                      <span>路径 {story1h.course ?? '—'}</span>
                      <span>付费 {formatPayerLabel(story1h.payer)}</span>
                      {story1h.handover && <span className="dn-amber">散户接盘</span>}
                      {story1h.unwind && <span className="dn-amber">减仓回落</span>}
                      {story1h.spot_dump && <span className="dn-amber">现货抛压</span>}
                    </div>
                  )}
                  {storySince && (
                    <div className="dn-pick-story-row">
                      <span>买后：</span>
                      <span>路径 {storySince.course ?? '—'}</span>
                      <span>付费 {formatPayerLabel(storySince.payer)}</span>
                      {storySince.handover && <span className="dn-amber">散户接盘</span>}
                      {storySince.unwind && <span className="dn-amber">减仓回落</span>}
                      {storySince.spot_dump && <span className="dn-amber">现货抛压</span>}
                    </div>
                  )}
                </div>
              )}
            </div>

            <div className="dn-pick-detail-right">
              {/* 1. Matched cycle & stage */}
              <div className="dn-pick-v6-summary-bar">
                <div>
                  <span className="dn-muted">匹配周期：</span>
                  {matchSym ? (
                    matchCid != null ? (
                      <Link className="dn-pick-cycle-link" to={`/library/cycles/${matchCid}`}>
                        <strong>{coin(matchSym)}{matchMd ? ` ${matchMd}` : ''}</strong>
                      </Link>
                    ) : (
                      <strong>{coin(matchSym)}{matchMd ? ` ${matchMd}` : ''}</strong>
                    )
                  ) : (
                    <span>—</span>
                  )}
                  <span className="dn-pick-stage-pill">{matchStage}</span>
                  {detail.pick.matched_report_group && (
                    <span className="dn-pick-group-pill">组 {detail.pick.matched_report_group}</span>
                  )}
                </div>

                {/* 2. R12 Lag against tau (primary) + B/c & W/c_whole (reference) */}
                <div className="dn-pick-bc-bar">
                  {detail.pick.line_missing_warning ? (
                    <span className="dn-amber">⚠ 线缺失（暂持有）</span>
                  ) : (
                    <>
                      <span>
                        落后{' '}
                        <strong
                          className={
                            lagVal != null && tauVal != null && lagVal > tauVal
                              ? 'dn-down'
                              : lagVal != null && lagVal <= 0
                                ? 'dn-up'
                                : undefined
                          }
                        >
                          {lagVal != null ? lagVal.toFixed(2) : '—'}
                        </strong>
                        {' / 线 '}
                        <strong>{tauVal != null ? tauVal.toFixed(2) : '—'}</strong>
                      </span>
                      {lagBehind.length > 0 && (
                        <span className="dn-amber">
                          落后项：{lagBehind.map(k => pickKindLabel(k)).join('、')}
                        </span>
                      )}
                      {bVal != null && cVal != null && (
                        <span className="dn-muted">
                          B {bVal.toFixed(2)}/{cVal.toFixed(2)}
                        </span>
                      )}
                      {wVal != null && cwVal != null && (
                        <span className="dn-muted">
                          W {wVal.toFixed(2)}/{cwVal.toFixed(2)}
                        </span>
                      )}
                    </>
                  )}
                  <span>换仓 <strong>{detail.pick.switch_count ?? 0}/1</strong></span>
                </div>
              </div>

              {lagEkEntries.length > 0 && (
                <div className="dn-pick-lag-ek-row" aria-label="各类落后分项">
                  <span className="dn-muted">分项落后：</span>
                  {lagEkEntries.map(([k, v]) => (
                    <span
                      key={k}
                      className={`dn-pick-lag-chip${lagBehindSet.has(k) ? ' is-behind' : ''}`}
                    >
                      {pickKindLabel(k)} {v != null ? v.toFixed(2) : '—'}
                    </span>
                  ))}
                </div>
              )}

              {/* 3. Kinds side by side (coin / cycle) */}
              {kinds.length > 0 ? (
                <div className="dn-pick-kinds-table" role="table" aria-label="各类指标币与周期对比">
                  <div className="dn-pick-kinds-head" role="row">
                    <span role="columnheader">数据类</span>
                    <span role="columnheader">当前币</span>
                    <span role="columnheader">匹配周期</span>
                    <span role="columnheader">入场差</span>
                    <span role="columnheader">买后 B比</span>
                  </div>
                  {kinds.map(k => {
                    const isBreach =
                      detail.pick.latest_b_kind === k.kind
                      && bVal != null
                      && cVal != null
                      && bVal > cVal;
                    return (
                      <div
                        key={k.kind}
                        className={`dn-pick-kinds-row${isBreach ? ' is-breach' : ''}`}
                        role="row"
                      >
                        <span role="cell">{pickKindLabel(k.kind)}</span>
                        <span role="cell">{formatKindValue(k.coin_val, k.unit)}</span>
                        <span role="cell">{formatKindValue(k.cycle_val, k.unit)}</span>
                        <span role="cell">
                          {k.entry_dist != null ? k.entry_dist.toFixed(2) : '—'}
                        </span>
                        <span role="cell">
                          {k.b_ratio != null ? k.b_ratio.toFixed(2) : '—'}
                        </span>
                      </div>
                    );
                  })}
                </div>
              ) : (
                <p className="dn-empty">暂无分类对比数据</p>
              )}

              {/* 4. Switches */}
              {switches.length > 0 && (
                <div className="dn-pick-switches">
                  <div className="dn-pick-section-lbl">换仓记录 ({switches.length}/1)</div>
                  {switches.map((sw, idx) => (
                    <div key={idx} className="dn-pick-switch-row">
                      <span>{beijing(sw.bar_time ?? null, true)}</span>
                      <span>
                        {sw.from_symbol ? coin(sw.from_symbol) : '—'} →{' '}
                        <strong>{sw.to_symbol ? coin(sw.to_symbol) : '—'}</strong>
                      </span>
                      {sw.breach_kind && (
                        <span className="dn-muted">触发：{pickKindLabel(sw.breach_kind)}</span>
                      )}
                    </div>
                  ))}
                </div>
              )}

              {detail.checks.length > 0 && (
                <p className="dn-pick-checks-note">
                  已跟踪复查 {detail.checks.length} 次 · 最近 {beijing(detail.checks[detail.checks.length - 1].bar_time, true)}
                </p>
              )}
            </div>
          </div>
        )}
      </div>
    </section>
  );
}
