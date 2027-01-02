import { useMemo, useState } from 'react';
import { useQuery, type UseQueryResult } from '@tanstack/react-query';
import { Link } from 'react-router-dom';
import { authHttp } from '../auth';
import {
  beijing,
  coin,
  formatPickDuration,
  formatPickPct,
  isValidDeskPicksResponse,
  price,
  retTone,
  searchDeskStars,
  signedPercent,
  v8OkxStatusDisplay,
  v8StateDisplay,
  type DeskPicksResponse,
  type StarCoin,
  type V8NearMissItem,
  type V8Scorecard,
  type V8TradeSummary,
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

function TradeRow({
  trade,
  selected,
  onSelect,
  nowMs,
}: {
  trade: V8TradeSummary;
  selected: boolean;
  onSelect: (trade: V8TradeSummary) => void;
  nowMs: number;
}) {
  const badge = v8StateDisplay(trade);
  const okxChip = v8OkxStatusDisplay(trade.okx_status);
  const nowPrice =
    trade.state === 'closed'
      ? trade.exit_price
      : (trade.latest_close ?? trade.last_price ?? trade.decision_close);
  const resultText =
    trade.state === 'closed' && !trade.funding_resolved
      ? `${formatPickPct(trade.result_pct, 1)} 等资金费`
      : trade.state === 'pending_entry'
        ? '待下根成交'
        : trade.state === 'cancelled'
          ? '未成交'
          : formatPickPct(trade.result_pct, 1);

  const durationText =
    trade.state === 'closed' && trade.hold_minutes != null
      ? trade.hold_minutes < 60
        ? `持仓 ${trade.hold_minutes} 分钟`
        : `持仓 ${Math.floor(trade.hold_minutes / 60)} 小时${trade.hold_minutes % 60 ? ` ${trade.hold_minutes % 60} 分` : ''}`
      : trade.entry_bar
        ? `已拿 ${formatPickDuration(trade.entry_bar, nowMs)}`
        : beijing(trade.decision_bar);

  return (
    <button
      type="button"
      className="dn-order-card"
      data-pick-id={trade.id}
      aria-pressed={selected}
      onClick={() => onSelect(trade)}
    >
      <div className="dn-pick-top">
        <span className="dn-pick-id">
          <span className="dn-pick-dir is-short">做空</span>
          <span className="dn-pick-sym">{coin(trade.symbol)}</span>
          <span className={`dn-pick-bc-chip is-${badge.tone}`}>{badge.label}</span>
          <span
            className={`dn-pick-bc-chip is-${okxChip.tone}`}
            data-okx-status={trade.okx_status ?? 'unknown'}
          >
            {okxChip.label}
          </span>
        </span>
        <span className={`dn-pick-meta ${retTone(trade.result_pct)}`}>
          {resultText}
        </span>
      </div>
      <div className="dn-order-line">
        <span>
          成交 {trade.entry_price != null ? price(trade.entry_price) : '待成交'} · 现价{' '}
          {price(nowPrice)}
        </span>
        <span>认错线 {price(trade.rebound_high)}</span>
      </div>
      <div className="dn-order-line">
        <span>{trade.reason_text}</span>
        <span className="dn-muted">{durationText}</span>
      </div>
      {trade.state === 'pending_exit' && (
        <div className="dn-order-line">
          <span className="dn-down">
            已触发平仓，等待下一根有价格的 K 线成交
            {trade.exit_delay_bars > 0 ? `（已等 ${trade.exit_delay_bars} 根）` : ''}
          </span>
        </div>
      )}
    </button>
  );
}

function NearMissList({ items }: { items: readonly V8NearMissItem[] }) {
  if (!items.length) return null;
  return (
    <div className="dn-picks-group" role="region" aria-label="就差哪一条">
      <div className="dn-pick-section-lbl">就差哪一条</div>
      {items.map(item => {
        const okxChip = v8OkxStatusDisplay(item.okx_status);
        return (
          <div
            key={item.symbol}
            className="dn-order-card"
            data-near-miss={item.symbol}
          >
            <div className="dn-pick-top">
              <span className="dn-pick-id">
                <span className="dn-pick-sym">{coin(item.symbol)}</span>
                <span
                  className={`dn-pick-bc-chip is-${okxChip.tone}`}
                  data-okx-status={item.okx_status ?? 'unknown'}
                >
                  {okxChip.label}
                </span>
                {item.rise_pct != null && (
                  <span className="dn-pick-bc-chip is-muted">
                    三天 +{Math.round(item.rise_pct)}%
                  </span>
                )}
              </span>
              <span className="dn-pick-meta dn-muted">
                {item.close != null ? price(item.close) : '—'}
              </span>
            </div>
            <div className="dn-order-line">
              <span>{item.missing_text}</span>
            </div>
          </div>
        );
      })}
    </div>
  );
}

function V8ScorecardBox({ scorecard }: { scorecard: V8Scorecard }) {
  const verdictTone = scorecard.checkpoint_failed
    ? 'is-red'
    : scorecard.trades < 25
      ? 'is-muted'
      : 'is-green';
  const okxOnly = scorecard.okx_only ?? {
    trades: 0,
    win_rate_pct: null,
    mean_net_pct: null,
    mean_without_best3_pct: null,
    worst_pct: null,
  };

  return (
    <div className="dn-picks-scorecard" role="region" aria-label="成绩">
      <div className="dn-sc-head">
        <span className="dn-sc-title">
          <span>成绩</span>
          <span className={`dn-sc-verdict ${verdictTone}`}>
            {scorecard.verdict_label}
          </span>
        </span>
        <span className="dn-sc-unset">
          已结算 {scorecard.trades} 笔
          {scorecard.unresolved_funding_count > 0
            ? `（另有 ${scorecard.unresolved_funding_count} 笔等资金费）`
            : ''}
        </span>
      </div>

      <div className="dn-sc-grid">
        <div className="dn-sc-cell">
          <span className="dn-sc-lbl">胜率</span>
          <span className="dn-sc-val">
            {scorecard.win_rate_pct != null
              ? `${scorecard.win_rate_pct.toFixed(1)}%`
              : '—'}
          </span>
        </div>
        <div className="dn-sc-cell">
          <span className="dn-sc-lbl">平均每笔</span>
          <span className={`dn-sc-val ${retTone(scorecard.mean_net_pct)}`}>
            {formatPickPct(scorecard.mean_net_pct, 2)}
          </span>
        </div>
        <div className="dn-sc-cell">
          <span className="dn-sc-lbl">去掉最好 3 笔</span>
          <span
            className={`dn-sc-val ${retTone(scorecard.mean_without_best3_pct)}`}
          >
            {formatPickPct(scorecard.mean_without_best3_pct, 2)}
          </span>
        </div>
        <div className="dn-sc-cell">
          <span className="dn-sc-lbl">一般亏 / 最多亏</span>
          <span className="dn-sc-val dn-down">
            {formatPickPct(scorecard.median_loss_pct, 1)} /{' '}
            {formatPickPct(scorecard.worst_pct, 1)}
          </span>
        </div>
        <div className="dn-sc-cell">
          <span className="dn-sc-lbl">比空大盘多赚</span>
          <span
            className={`dn-sc-val ${retTone(scorecard.excess_over_market_pct)}`}
          >
            {formatPickPct(scorecard.excess_over_market_pct, 2)}
          </span>
        </div>
        <div className="dn-sc-cell">
          <span className="dn-sc-lbl">胜 / 负</span>
          <span className="dn-sc-val">
            {scorecard.wins} / {scorecard.losses}
          </span>
        </div>
      </div>

      <div className="dn-sc-okx-line" role="group" aria-label="只算 OKX 能做的">
        <span className="dn-sc-okx-lbl">只算 OKX 能做的</span>
        <span className="dn-sc-okx-stats">
          <span>{okxOnly.trades} 笔</span>
          <span>
            胜率{' '}
            {okxOnly.win_rate_pct != null
              ? `${okxOnly.win_rate_pct.toFixed(1)}%`
              : '—'}
          </span>
          <span className={retTone(okxOnly.mean_net_pct)}>
            平均 {formatPickPct(okxOnly.mean_net_pct, 2)}
          </span>
          <span className={retTone(okxOnly.mean_without_best3_pct)}>
            去前 3 {formatPickPct(okxOnly.mean_without_best3_pct, 2)}
          </span>
          <span className="dn-down">
            最差 {formatPickPct(okxOnly.worst_pct, 1)}
          </span>
        </span>
      </div>

      <div className="dn-sc-foot" role="group" aria-label="检查点">
        {scorecard.checkpoints.map(cp => {
          const cpTone =
            cp.status === 'failed'
              ? 'is-red'
              : cp.status === 'passed'
                ? 'is-green'
                : 'is-muted';
          return (
            <span
              key={cp.target}
              className={`dn-pick-bc-chip ${cpTone}`}
              data-checkpoint={cp.target}
              title={cp.reasons.length ? cp.reasons.join('；') : undefined}
            >
              {cp.target} 笔：{cp.label}
            </span>
          );
        })}
      </div>
      {scorecard.checkpoint_failed && (
        <div className="dn-picks-missing-bar">
          检查点不合格：
          {scorecard.checkpoints
            .filter(cp => cp.status === 'failed')
            .map(cp => `${cp.target} 笔（${cp.reasons.join('、')}）`)
            .join('；')}
        </div>
      )}
    </div>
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
  stars: readonly StarCoin[];
  selectedSymbol?: string;
  selectedPickId: number | null;
  onSelectPick: (trade: V8TradeSummary) => void;
  onPickSymbol: (symbol: string) => void;
  nowMs: number;
  query: UseQueryResult<DeskPicksResponse>;
}) {
  const [search, setSearch] = useState('');
  const searchResults = useMemo(() => searchDeskStars(stars, search), [stars, search]);
  const isSearching = search.trim().length > 0;
  const rawData = query.data;
  const data = isValidDeskPicksResponse(rawData) ? rawData : null;
  const invalidPayload = !query.isError && rawData != null && data == null;
  const scan = data?.latest_scan ?? null;

  const headerSub = scan
    ? `看了 ${scan.coins} 个币 · ${beijing(scan.decided_at)}`
    : data?.status === 'never_ran'
      ? '未扫描'
      : '';

  return (
    <section className="dn-panel dn-picks" aria-label="实时选币">
      <div className="dn-panel-head">
        <h2>◆ 实时选币</h2>
        {headerSub && <span className="dn-panel-sub">{headerSub}</span>}
      </div>
      <div className="dn-panel-body dn-picks-body">
        <input
          type="search"
          className="dn-picks-search"
          aria-label="搜币"
          placeholder="搜币（如 BTC、ETH）"
          value={search}
          onChange={e => setSearch(e.target.value)}
        />

        {isSearching ? (
          <div className="dn-picks-scroll" role="region" aria-label="搜币结果">
            {searchResults.length === 0 ? (
              <p className="dn-empty">未找到匹配合约</p>
            ) : (
              searchResults.slice(0, 30).map(item => (
                <div key={item.symbol} className="dn-picks-search-row">
                  <button
                    type="button"
                    className="dn-order-card"
                    aria-pressed={item.symbol === selectedSymbol}
                    onClick={() => onPickSymbol(item.symbol)}
                  >
                    <div className="dn-pick-top">
                      <span className="dn-pick-sym">{coin(item.symbol)}</span>
                      <span className={`dn-pick-meta ${retTone(item.change_24h)}`}>
                        <span>{price(item.price)}</span>
                        <span>{signedPercent(item.change_24h, 1)}</span>
                      </span>
                    </div>
                  </button>
                  <Link
                    to={`/markets/${encodeURIComponent(item.symbol)}`}
                    className="dn-picks-search-link"
                    aria-label={`查看 ${coin(item.symbol)} 详情`}
                  >
                    详情
                  </Link>
                </div>
              ))
            )}
          </div>
        ) : (
          <div className="dn-picks-scroll">
            <div className="dn-picks-missing-bar">只记录，不下单</div>

            {query.isError || invalidPayload ? (
              <p className="dn-empty" role="alert">
                读取失败
              </p>
            ) : !data ? (
              <p className="dn-empty" role="status">
                加载实时选币…
              </p>
            ) : (
              <>
                {data.stale && data.scan_age_minutes != null && (
                  <div className="dn-picks-missing-bar">
                    选币停了 {data.scan_age_minutes} 分钟
                  </div>
                )}

                {data.status === 'never_ran' ? (
                  <p className="dn-empty">还没开始选币</p>
                ) : scan?.status === 'failed' ? (
                  <p className="dn-empty">这一轮选币出错</p>
                ) : scan?.status === 'late' ? (
                  <p className="dn-empty">这一轮数据没到齐，只看了有数据的币</p>
                ) : scan?.status === 'not_scanned' ? (
                  <p className="dn-empty">这一轮没有选</p>
                ) : null}

                <div className="dn-picks-group" role="region" aria-label="进行中空单">
                  <div className="dn-pick-section-lbl">
                    进行中空单（{data.open_trades.length}）
                  </div>
                  {data.open_trades.length === 0 ? (
                    scan?.status === 'ok' && !data.stale ? (
                      <p className="dn-empty">当前没有进行中的空单</p>
                    ) : null
                  ) : (
                    data.open_trades.map(tr => (
                      <TradeRow
                        key={tr.id}
                        trade={tr}
                        selected={tr.id === selectedPickId}
                        onSelect={onSelectPick}
                        nowMs={nowMs}
                      />
                    ))
                  )}
                </div>

                {data.recent_closed.length > 0 && (
                  <div className="dn-picks-group" role="region" aria-label="最近平仓">
                    <div className="dn-pick-section-lbl">最近平仓</div>
                    {data.recent_closed.map(tr => (
                      <TradeRow
                        key={tr.id}
                        trade={tr}
                        selected={tr.id === selectedPickId}
                        onSelect={onSelectPick}
                        nowMs={nowMs}
                      />
                    ))}
                  </div>
                )}

                <NearMissList items={data.near_misses} />

                <V8ScorecardBox scorecard={data.scorecard} />
              </>
            )}
          </div>
        )}
      </div>
    </section>
  );
}
