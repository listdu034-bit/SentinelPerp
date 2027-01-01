import { useMemo, useState } from 'react';
import { useQuery, type UseQueryResult } from '@tanstack/react-query';
import { Link } from 'react-router-dom';
import { authHttp } from '../auth';
import {
  beijing,
  coin,
  formatMonthDay,
  formatPickDuration,
  formatPickPct,
  nearMissPips,
  pickExitReasonLabel,
  pickStateDisplay,
  pipVisualTone,
  price,
  retTone,
  searchDeskStars,
  signedPercent,
  summarizePips,
  type DeskPicksResponse,
  type LivePickSummary,
  type PipClass,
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

function NinePips({ pips }: { pips: readonly PipClass[] }) {
  const summary = summarizePips(pips);
  return (
    <span className="dn-pips" aria-label={summary} title={summary}>
      {pips.map((cls, idx) => (
        <i key={idx} className={`dn-pip is-${pipVisualTone(cls)}`} aria-hidden="true" />
      ))}
      <span className="dn-sr-only">{summary}</span>
    </span>
  );
}

function pickSummaryLine(
  pick: LivePickSummary,
  section: 'scan' | 'open' | 'left',
  nowMs: number,
): string {
  if (section === 'scan') {
    const top = pick.top_neighbour;
    if (top) {
      const md = formatMonthDay(top.ref_at);
      return md ? `最像 ${coin(top.symbol)} ${md} 那段` : `最像 ${coin(top.symbol)} 那段`;
    }
    if (pick.closeness != null) {
      return `距离比 ${pick.closeness.toFixed(2)}`;
    }
    return '等待下一根收盘确认';
  }

  if (section === 'open') {
    const dur = formatPickDuration(pick.entry_bar ?? pick.decision_bar, nowMs);
    const parts: string[] = [];
    if (dur) parts.push(`选中 ${dur}`);
    if (pick.change_pct != null) parts.push(formatPickPct(pick.change_pct));
    return parts.join(' · ') || '持续跟踪中';
  }

  const endMs = Date.parse(pick.exit_bar ?? pick.last_checked_bar ?? pick.updated_at);
  const dur = formatPickDuration(
    pick.entry_bar ?? pick.decision_bar,
    Number.isNaN(endMs) ? nowMs : endMs,
  );
  const pct = pick.exit_change_pct ?? pick.change_pct;
  const reason = pickExitReasonLabel(pick.exit_reason);
  const parts: string[] = [];
  if (dur) parts.push(`选中 ${dur}`);
  if (pct != null) parts.push(formatPickPct(pct));
  if (reason) parts.push(reason);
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
      <NinePips pips={pick.pips} />
      <small className="dn-pick-line">{line}</small>
    </button>
  );
}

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

  const scanPicks = data?.scan_picks ?? [];
  const scanPickIds = new Set(scanPicks.map(p => p.id));
  const openPicks = (data?.open_picks ?? []).filter(p => !scanPickIds.has(p.id));
  const recentLeft = data?.recent_left ?? [];
  const nearMisses = data?.near_misses ?? [];
  const isScanFailed = data?.status === 'failed' || latestScan?.status === 'failed';
  const isScanLate = !isScanFailed && (data?.status === 'late' || latestScan?.status === 'late');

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
                  </div>
                ) : (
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
                          const pips = nearMissPips(item);
                          const isSelected = item.symbol === selectedSymbol;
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
                              <NinePips pips={pips} />
                              <small className="dn-pick-line">
                                {item.missing || `只有 ${item.n_rise} 段接着涨，要 6 段`}
                              </small>
                            </button>
                          );
                        })}
                      </>
                    )}
                  </div>
                )}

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

        <p className="dn-picks-foot">只选币，不下单</p>
      </div>
    </section>
  );
}
