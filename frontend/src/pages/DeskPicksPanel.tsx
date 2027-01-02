import { useMemo, useState } from 'react';
import { useQuery, type UseQueryResult } from '@tanstack/react-query';
import { Link } from 'react-router-dom';
import { authHttp } from '../auth';
import {
  beijing,
  coin,
  formatKindValue,
  formatMissingKinds,
  formatMonthDay,
  formatPickDuration,
  formatPickPct,
  pickExitReasonLabel,
  pickKindLabel,
  pickStageLabel,
  pickStateDisplay,
  price,
  retTone,
  searchDeskStars,
  signedPercent,
  v7RouteLabel,
  v7StateLabel,
  v7StoryLabel,
  v7TagLabel,
  v7WatchBlockLabel,
  type DeskPicksResponse,
  type LivePickScorecard,
  type LivePickSummary,
  type ScorecardStats,
  type StarCoin,
} from './deskData';

export const DESK_PICKS_ENDPOINT = '/api/desk/picks';

export function useDeskPicks() {
  return useQuery({
    queryKey: ['desk-picks'],
    queryFn: async ({ signal }) =>
      (await authHttp.get<DeskPicksResponse>(DESK_PICKS_ENDPOINT, { signal })).data,
    refetchInterval: 30_000,
    refetchIntervalInBackground: false,
    retry: false,
  });
}

function MatchedBadge({ pick }: { pick: LivePickSummary }) {
  const sym = pick.matched_symbol ?? pick.top_neighbour?.symbol;
  const ptAt = pick.matched_point_at ?? pick.top_neighbour?.ref_at;
  const md = formatMonthDay(ptAt);
  const stage = pick.matched_stage
    ? pickStageLabel(pick.matched_stage)
    : pick.top_neighbour?.class === 'rise'
      ? '还在涨'
      : null;
  const lagVal = pick.latest_lag_value;
  const tauVal = pick.latest_lag_tau;
  const lagTone =
    lagVal != null && tauVal != null
      ? lagVal > tauVal
        ? 'is-red'
        : lagVal > 0
          ? 'is-warn'
          : 'is-green'
      : 'is-muted';

  return (
    <span className="dn-pick-v6-meta">
      {sym && (
        <span className="dn-pick-match-chip" title="匹配周期及阶段">
          {coin(sym)}
          {md ? ` ${md}` : ''}
          {stage ? ` · ${stage}` : ''}
          {pick.matched_report_group ? ` [${pick.matched_report_group}]` : ''}
        </span>
      )}
      {pick.line_missing_warning ? (
        <span className="dn-pick-bc-chip is-warn" title="离场阈值线缺失，暂持有">
          线缺失
        </span>
      ) : lagVal != null && tauVal != null ? (
        <span className={`dn-pick-bc-chip ${lagTone}`} title="相对匹配周期的落后度对比离场线">
          落后 {lagVal.toFixed(2)} / {tauVal.toFixed(2)}
        </span>
      ) : pick.closeness != null ? (
        <span className="dn-pick-bc-chip is-muted" title="入场距离比 D / T50">
          D/T50 {pick.closeness.toFixed(2)}
        </span>
      ) : null}
      {pick.watch_route && (
        <span className="dn-pick-bc-chip is-muted" title="V7 观察路线">
          {v7RouteLabel(pick.watch_route)}
          {pick.buy_story ? `·${v7StoryLabel(pick.buy_story)}` : ''}
        </span>
      )}
      {pick.latest_v7_state && (
        <span
          className={`dn-pick-bc-chip ${
            pick.latest_v7_state === 'weakness'
              ? 'is-red'
              : pick.latest_v7_state === 'demand'
                ? 'is-green'
                : 'is-muted'
          }`}
          title="V7 当前状态"
        >
          {v7StateLabel(pick.latest_v7_state)}
          {pick.latest_v7_story ? `·${v7StoryLabel(pick.latest_v7_story)}` : ''}
        </span>
      )}
      {(pick.switch_count ?? 0) > 0 && (
        <span className="dn-pick-sw-chip" title="已切换参考周期">
          换仓 {pick.switch_count}/1
        </span>
      )}
    </span>
  );
}

function CompactKindsPreview({ pick }: { pick: LivePickSummary }) {
  const comps = pick.kind_comparisons ?? [];
  if (!comps.length) return null;
  // Highlight the worst/driving kind plus price & oi side by side (coin / cycle)
  const focusKeys = new Set<string>(['price', 'oi']);
  if (pick.latest_b_kind) focusKeys.add(pick.latest_b_kind);
  else if (pick.entry_worst_kind) focusKeys.add(pick.entry_worst_kind);
  const shown = comps.filter(c => focusKeys.has(c.kind)).slice(0, 3);
  if (!shown.length) return null;
  return (
    <span className="dn-pick-kinds-mini">
      {shown.map(item => (
        <span key={item.kind} className="dn-pick-kind-pair">
          <span className="dn-muted">{pickKindLabel(item.kind)}</span>
          <span>
            {formatKindValue(item.coin_val, item.unit)}/{formatKindValue(item.cycle_val, item.unit)}
          </span>
        </span>
      ))}
    </span>
  );
}

function pickSummaryLine(
  pick: LivePickSummary,
  section: 'scan' | 'open' | 'left',
  nowMs: number,
): string {
  if (section === 'scan') {
    const parts: string[] = [];
    if (pick.scan_rank != null) parts.push(`本轮 #${pick.scan_rank}`);
    if (pick.entry_worst_kind) {
      parts.push(`最弱 ${pickKindLabel(pick.entry_worst_kind)}`);
    }
    if (pick.closeness != null) parts.push(`D/T50 ${pick.closeness.toFixed(2)}`);
    return parts.join(' · ') || '等待下一根收盘确认';
  }

  if (section === 'open') {
    const dur = formatPickDuration(pick.entry_bar ?? pick.decision_bar, nowMs);
    const parts: string[] = [];
    if (dur) parts.push(`选中 ${dur}`);
    if (pick.change_pct != null) parts.push(formatPickPct(pick.change_pct));
    const behind = pick.latest_lag_behind_kinds ?? [];
    if (behind.length > 0) {
      parts.push(`落后：${behind.map(k => pickKindLabel(k)).join('、')}`);
    }
    return parts.join(' · ') || '持续跟踪中';
  }

  const endMs = Date.parse(pick.exit_bar ?? pick.last_checked_bar ?? pick.updated_at);
  const dur = formatPickDuration(
    pick.entry_bar ?? pick.decision_bar,
    Number.isNaN(endMs) ? nowMs : endMs,
  );
  const pct = pick.net_return_pct ?? pick.exit_change_pct ?? pick.change_pct;
  const reason = pickExitReasonLabel(pick.exit_reason);
  const parts: string[] = [];
  if (dur) parts.push(`选中 ${dur}`);
  if (pct != null) parts.push(`净 ${formatPickPct(pct)}`);
  if (reason) parts.push(reason);
  if (pick.post_exit_1h_pct != null || pick.post_exit_4h_pct != null || pick.post_exit_24h_pct != null) {
    const postParts: string[] = [];
    if (pick.post_exit_1h_pct != null) postParts.push(`1h ${formatPickPct(pick.post_exit_1h_pct)}`);
    if (pick.post_exit_4h_pct != null) postParts.push(`4h ${formatPickPct(pick.post_exit_4h_pct)}`);
    if (pick.post_exit_24h_pct != null) postParts.push(`24h ${formatPickPct(pick.post_exit_24h_pct)}`);
    parts.push(`离后 ${postParts.join('/')}`);
  }
  return parts.join(' · ') || '已退出';
}

function PickRow({
  pick,
  section,
  selected,
  nowMs,
  onSelect,
}: {
  pick: LivePickSummary;
  section: 'scan' | 'open' | 'left';
  selected: boolean;
  nowMs: number;
  onSelect: (pick: LivePickSummary) => void;
}) {
  const badge = pickStateDisplay(pick);
  const line = pickSummaryLine(pick, section, nowMs);
  return (
    <button
      type="button"
      className="dn-pick-card"
      data-pick-id={pick.id}
      data-pick-symbol={pick.symbol}
      aria-pressed={selected}
      onClick={() => onSelect(pick)}
    >
      <span className="dn-pick-main">
        <strong className="dn-pick-coin">{coin(pick.symbol)}</strong>
        <span className={`dn-pick-state is-${badge.tone}`}>{badge.label}</span>
      </span>
      <MatchedBadge pick={pick} />
      <CompactKindsPreview pick={pick} />
      <small className="dn-pick-line">{line}</small>
    </button>
  );
}

function ScorecardBlock({ scorecard }: { scorecard?: LivePickScorecard }) {
  const [mode, setMode] = useState<'all' | 'capped'>('all');
  const [expanded, setExpanded] = useState(false);
  if (!scorecard) return null;

  const hasCap = scorecard.max_concurrent != null && scorecard.capped_picks != null;
  const activeMode = mode === 'capped' && hasCap ? 'capped' : 'all';
  const stats: ScorecardStats =
    activeMode === 'capped' && scorecard.capped_picks
      ? scorecard.capped_picks
      : scorecard.all_picks;

  const verdictTone =
    stats.verdict_status === 'target_reached'
      ? 'is-green'
      : stats.verdict_status === 'below_target_small_losses'
        ? 'is-warn'
        : stats.verdict_status === 'early_fail' || stats.verdict_status === 'failed'
          ? 'is-red'
          : 'is-muted';

  return (
    <div className="dn-picks-scorecard" role="region" aria-label="选币记分卡">
      <div className="dn-sc-head">
        <span className="dn-sc-title">
          记分卡 v{scorecard.rule_version}
          <span className={`dn-sc-verdict ${verdictTone}`}>{stats.verdict_label}</span>
        </span>
        <div className="dn-sc-tabs">
          <button
            type="button"
            className="dn-sc-tab"
            aria-pressed={activeMode === 'all'}
            onClick={() => setMode('all')}
          >
            全部 ({scorecard.all_picks.closed_count})
          </button>
          {hasCap ? (
            <button
              type="button"
              className="dn-sc-tab"
              aria-pressed={activeMode === 'capped'}
              onClick={() => setMode('capped')}
            >
              上限{scorecard.max_concurrent} ({scorecard.capped_picks!.closed_count})
            </button>
          ) : (
            <span className="dn-sc-unset" title="在设置页配置币安最大同时开仓数后自动计算">
              上限未设置
            </span>
          )}
        </div>
      </div>

      <div className="dn-sc-grid">
        <div className="dn-sc-cell">
          <span className="dn-sc-lbl">胜率 / 目标60%</span>
          <strong className="dn-sc-val">
            {stats.win_rate_pct != null ? `${stats.win_rate_pct.toFixed(1)}%` : '—'}
          </strong>
        </div>
        <div className="dn-sc-cell">
          <span className="dn-sc-lbl">净收益</span>
          <strong className={`dn-sc-val ${retTone(stats.total_net_return_pct)}`}>
            {stats.closed_count > 0 ? formatPickPct(stats.total_net_return_pct) : '—'}
          </strong>
        </div>
        <div className="dn-sc-cell">
          <span className="dn-sc-lbl">PF</span>
          <strong className="dn-sc-val">
            {stats.profit_factor != null ? stats.profit_factor.toFixed(2) : '—'}
          </strong>
        </div>
        <div className="dn-sc-cell">
          <span className="dn-sc-lbl">买错均亏/时</span>
          <strong className="dn-sc-val">
            {stats.avg_loss_wrong_buy_pct != null
              ? `${formatPickPct(stats.avg_loss_wrong_buy_pct)}/${Math.round(stats.median_minutes_to_wrong_buy ?? 0)}m`
              : '—'}
          </strong>
        </div>
      </div>

      <div className="dn-sc-foot">
        <span>
          已扣 {stats.fee_per_round_trip_pct.toFixed(2)}%/往返 + 资金费
          {stats.closed_count > 0 ? ` (${stats.total_funding_pct.toFixed(2)}%)` : ''}
        </span>
        {stats.closed_count > 0 && (
          <button
            type="button"
            className="dn-sc-more-btn"
            aria-expanded={expanded}
            onClick={() => setExpanded(v => !v)}
          >
            {expanded ? '收起明细' : '分组与事后价'}
          </button>
        )}
      </div>

      {stats.verdict_sample && stats.closed_count > stats.verdict_sample.closed_count && (
        <div className="dn-sc-sub">
          <strong>定案样本（前 {stats.verdict_sample.closed_count} 笔）：</strong>
          胜率 {stats.verdict_sample.win_rate_pct != null ? `${stats.verdict_sample.win_rate_pct.toFixed(1)}%` : '—'} ·
          净 {formatPickPct(stats.verdict_sample.total_net_return_pct)}
          {stats.verdict_sample.profit_factor != null ? ` · PF ${stats.verdict_sample.profit_factor.toFixed(2)}` : ''}
        </div>
      )}

      {stats.verdict_reasons.length > 0 && (
        <div className="dn-sc-sub">
          {stats.verdict_reasons.join(' · ')}
        </div>
      )}

      {expanded && stats.closed_count > 0 && (
        <div className="dn-sc-details">
          <div className="dn-sc-sub">
            <strong>离场后价格中位：</strong>
            1h {formatPickPct(stats.post_exit_summary.med_1h_pct)} ({stats.post_exit_summary.count_1h}) ·
            4h {formatPickPct(stats.post_exit_summary.med_4h_pct)} ({stats.post_exit_summary.count_4h}) ·
            24h {formatPickPct(stats.post_exit_summary.med_24h_pct)} ({stats.post_exit_summary.count_24h})
          </div>
          {stats.by_route && stats.by_route.length > 0 && (
            <div className="dn-sc-sub">
              <strong>按路线：</strong>
              {stats.by_route
                .map(b => `${v7RouteLabel(b.key)} ${b.count}笔 胜${b.win_rate_pct ?? 0}% 均${formatPickPct(b.avg_net_pct)}`)
                .join(' · ')}
            </div>
          )}
          {stats.by_tag && stats.by_tag.length > 0 && (
            <div className="dn-sc-sub">
              <strong>按标签：</strong>
              {stats.by_tag
                .map(b => `${v7TagLabel(b.key)} ${b.count}笔 胜${b.win_rate_pct ?? 0}% 均${formatPickPct(b.avg_net_pct)}`)
                .join(' · ')}
            </div>
          )}
          {stats.by_report_group.length > 0 && (
            <div className="dn-sc-sub">
              <strong>按报告组：</strong>
              {stats.by_report_group
                .map(b => `${b.key} ${b.count}笔 胜${b.win_rate_pct ?? 0}% 均${formatPickPct(b.avg_net_pct)}`)
                .join(' · ')}
            </div>
          )}
          {stats.by_story_fact.course && stats.by_story_fact.course.length > 0 && (
            <div className="dn-sc-sub">
              <strong>按走势事实：</strong>
              {stats.by_story_fact.course
                .map(b => `${b.key} ${b.count}笔 胜${b.win_rate_pct ?? 0}%`)
                .join(' · ')}
            </div>
          )}
        </div>
      )}
    </div>
  );
}

const WATCH_PREVIEW_LIMIT = 8;

export default function DeskPicksPanel({
  stars,
  selectedSymbol,
  selectedPickId,
  onSelectPick,
  onPickSymbol,
  nowMs,
  query,
}: {
  stars: StarCoin[];
  selectedSymbol?: string;
  selectedPickId: number | null;
  onSelectPick: (pick: LivePickSummary) => void;
  onPickSymbol: (symbol: string) => void;
  nowMs: number;
  query: UseQueryResult<DeskPicksResponse>;
}) {
  const [search, setSearch] = useState('');
  const [showAllWatches, setShowAllWatches] = useState(false);
  const data = query.data;
  const latestScan = data?.latest_scan ?? null;
  const searchResults = useMemo(() => searchDeskStars(stars, search), [stars, search]);
  const isSearching = search.trim().length > 0;

  const headerSub = query.isError
    ? '读取失败'
    : !data
      ? '加载中…'
      : data.status === 'never_ran' || !latestScan
        ? '未开始'
        : `看了 ${latestScan.coins_scanned} 个币 · ${beijing(latestScan.decided_at)}`;

  const watching = data?.watching ?? [];
  const scanPicks = data?.scan_picks ?? [];
  const scanPickIds = new Set(scanPicks.map(p => p.id));
  const openPicks = (data?.open_picks ?? []).filter(p => !scanPickIds.has(p.id));
  const recentLeft = data?.recent_left ?? [];
  const nearMisses = data?.near_misses ?? [];
  const isScanFailed = data?.status === 'failed' || latestScan?.status === 'failed';
  const isScanLate = !isScanFailed && (data?.status === 'late' || latestScan?.status === 'late');
  const missingKindsText = formatMissingKinds(latestScan?.missing_kinds);

  return (
    <section className="dn-panel dn-picks" aria-label="实时选币">
      <div className="dn-panel-head">
        <h2>◆ 实时选币</h2>
        <span className="dn-panel-sub">{headerSub}</span>
      </div>
      <div className="dn-panel-body dn-picks-body">
        <input
          type="search"
          className="dn-picks-search"
          aria-label="搜币"
          placeholder="搜任意币，看走势和详情…"
          value={search}
          onChange={event => setSearch(event.target.value)}
        />

        {isSearching ? (
          <div className="dn-picks-scroll" role="region" aria-label="搜币结果">
            {searchResults.length === 0 ? (
              <p className="dn-empty">无匹配合约</p>
            ) : (
              <div className="dn-picks-search-list">
                {searchResults.slice(0, 50).map(item => {
                  const name = coin(item.symbol);
                  const isSelected = item.symbol === selectedSymbol;
                  return (
                    <div
                      key={item.symbol}
                      className={`dn-picks-search-row${isSelected ? ' is-selected' : ''}`}
                    >
                      <button
                        type="button"
                        className="dn-picks-search-pick"
                        aria-pressed={isSelected}
                        onClick={() => onPickSymbol(item.symbol)}
                      >
                        <span className="dn-picks-search-sym">{name}</span>
                        <span className="dn-picks-search-px">{price(item.price)}</span>
                        <span className={`dn-picks-search-chg ${retTone(item.change_24h)}`}>
                          {signedPercent(item.change_24h)}
                        </span>
                      </button>
                      <Link
                        className="dn-picks-search-link"
                        to={`/markets/${encodeURIComponent(item.symbol)}`}
                        aria-label={`查看 ${name} 详情`}
                      >
                        详情
                      </Link>
                    </div>
                  );
                })}
              </div>
            )}
          </div>
        ) : (
          <div className="dn-picks-scroll">
            {query.isError ? (
              <div className="dn-picks-status is-error" role="alert">
                读取失败
              </div>
            ) : !data ? (
              <p className="dn-empty" role="status">加载实时选币…</p>
            ) : data.status === 'never_ran' ? (
              <div className="dn-picks-status" role="status">
                还没开始选币
              </div>
            ) : (
              <>
                {(data.stale || data.status === 'stale') && (
                  <div className="dn-picks-status is-warn" role="status">
                    选币停了 {data.scan_age_minutes ?? 0} 分钟
                  </div>
                )}

                {missingKindsText && (
                  <div className="dn-picks-missing-bar" role="status">
                    缺数据未判断：{missingKindsText}
                  </div>
                )}

                <ScorecardBlock scorecard={data.scorecard} />

                {scanPicks.length > 0 ? (
                  <div className="dn-picks-group">
                    <h3 className="dn-picks-group-head">
                      <span>这一轮选中</span>
                      <span>{scanPicks.length}</span>
                    </h3>
                    {scanPicks.map(pick => (
                      <PickRow
                        key={pick.id}
                        pick={pick}
                        section="scan"
                        selected={selectedPickId === pick.id}
                        nowMs={nowMs}
                        onSelect={onSelectPick}
                      />
                    ))}
                  </div>
                ) : isScanFailed ? (
                  <div className="dn-picks-status is-error" role="status">
                    这一轮选币出错
                  </div>
                ) : isScanLate ? (
                  <div className="dn-picks-status is-warn" role="status">
                    这一轮数据没到齐，没有选
                    {missingKindsText ? `（缺 ${missingKindsText}）` : ''}
                  </div>
                ) : null}

                {openPicks.length > 0 && (
                  <div className="dn-picks-group">
                    <h3 className="dn-picks-group-head">
                      <span>已经选中，还在跟</span>
                      <span>{openPicks.length}</span>
                    </h3>
                    {openPicks.map(pick => (
                      <PickRow
                        key={pick.id}
                        pick={pick}
                        section="open"
                        selected={selectedPickId === pick.id}
                        nowMs={nowMs}
                        onSelect={onSelectPick}
                      />
                    ))}
                  </div>
                )}

                {watching.length > 0 && (
                  <div className="dn-picks-group" role="region" aria-label="盯住中">
                    <h3 className="dn-picks-group-head">
                      <span>盯住中 {watching.length} 个，还没买</span>
                    </h3>
                    {(showAllWatches ? watching : watching.slice(0, WATCH_PREVIEW_LIMIT)).map(item => {
                      const isSelected = item.symbol === selectedSymbol;
                      const storyText = v7StoryLabel(item.mark_story);
                      return (
                        <button
                          type="button"
                          key={item.symbol}
                          className="dn-pick-card is-watching"
                          data-watch-symbol={item.symbol}
                          aria-pressed={isSelected}
                          onClick={() => onPickSymbol(item.symbol)}
                        >
                          <span className="dn-pick-main">
                            <strong className="dn-pick-coin">{coin(item.symbol)}</strong>
                            <span className="dn-pick-state is-cyan">
                              {item.dip_seen ? '回踩过' : '盯住'}
                            </span>
                          </span>
                          <span className="dn-pick-v6-meta">
                            {storyText && (
                              <span className="dn-pick-match-chip">{storyText}</span>
                            )}
                            <span className="dn-pick-bc-chip is-muted">
                              站上 {price(item.mark_price)} 才确认 · 跌破 {price(item.watch_low)} 就丢掉
                            </span>
                          </span>
                          <small className="dn-pick-line">
                            {v7WatchBlockLabel(item.last_block_reason)}
                            {item.latest_close != null ? ` · 现价 ${price(item.latest_close)}` : ''}
                          </small>
                        </button>
                      );
                    })}
                    {watching.length > WATCH_PREVIEW_LIMIT && (
                      <button
                        type="button"
                        className="dn-sc-more-btn"
                        aria-expanded={showAllWatches}
                        onClick={() => setShowAllWatches(v => !v)}
                      >
                        {showAllWatches ? '收起' : '展开全部'}
                      </button>
                    )}
                  </div>
                )}

                {scanPicks.length === 0 && !isScanFailed && !isScanLate && (
                  <div className="dn-picks-group">
                    <h3 className="dn-picks-group-head">
                      <span>这一轮没有合格的</span>
                    </h3>
                    {nearMisses.length > 0 && (
                      <>
                        <h3 className="dn-picks-group-head">
                          <span>最接近的，还不能买</span>
                          <span>{nearMisses.length}</span>
                        </h3>
                        {nearMisses.map(item => {
                          const isSelected = item.symbol === selectedSymbol;
                          const mc = item.matched_cycle;
                          return (
                            <button
                              type="button"
                              key={item.symbol}
                              className="dn-pick-card is-near-miss"
                              data-near-miss={item.symbol}
                              aria-pressed={isSelected}
                              onClick={() => onPickSymbol(item.symbol)}
                            >
                              <span className="dn-pick-main">
                                <strong className="dn-pick-coin">{coin(item.symbol)}</strong>
                                <span className="dn-pick-state is-muted">差一点</span>
                              </span>
                              <span className="dn-pick-v6-meta">
                                {mc?.symbol && (
                                  <span className="dn-pick-match-chip">
                                    {coin(mc.symbol)}
                                    {mc.stage ? ` · ${pickStageLabel(mc.stage)}` : ''}
                                  </span>
                                )}
                                {item.closeness != null && (
                                  <span className="dn-pick-bc-chip is-muted">
                                    D/T50 {item.closeness.toFixed(2)}
                                  </span>
                                )}
                              </span>
                              <small className="dn-pick-line">
                                {item.missing || '整体距离超出阈值'}
                              </small>
                            </button>
                          );
                        })}
                      </>
                    )}
                  </div>
                )}

                {recentLeft.length > 0 && (
                  <div className="dn-picks-group">
                    <h3 className="dn-picks-group-head">
                      <span>刚走的</span>
                      <span>{recentLeft.length}</span>
                    </h3>
                    {recentLeft.map(pick => (
                      <PickRow
                        key={pick.id}
                        pick={pick}
                        section="left"
                        selected={selectedPickId === pick.id}
                        nowMs={nowMs}
                        onSelect={onSelectPick}
                      />
                    ))}
                  </div>
                )}
              </>
            )}
          </div>
        )}

        <p className="dn-picks-foot">卖出规则还没验证有效，只记录，不下单</p>
      </div>
    </section>
  );
}
