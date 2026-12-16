import { useState, useSyncExternalStore } from 'react';
import { Link, useSearchParams } from 'react-router-dom';
import type {
  CoinPick,
  PaperShortSummaryResponse,
  PickHistoryDays,
  PickTrack,
  PicksSummary,
} from '../types';
import { coin, price, signedPercent } from './deskData';
import {
  EMPTY_SUMMARY,
  HYPOTHESIS_NOTE,
  PICK_DAYS_OPTIONS,
  PICK_TRACKS,
  PICKS_NOTE,
  firstTouchInfo,
  formatUtcShort,
  hitRatePercent,
  isHypothesisTrack,
  parsePickTrack,
  pickAiText,
  retTone,
  stoppedTrackNote,
  usePaperShortSummary,
  usePicksHistory,
} from './picksData';
import './desk.css';
import './picks.css';

const subscribePhone = (listener: () => void) => {
  if (typeof window === 'undefined' || typeof window.matchMedia !== 'function') {
    return () => {};
  }
  const media = window.matchMedia('(max-width: 760px)');
  media.addEventListener?.('change', listener);
  return () => media.removeEventListener?.('change', listener);
};

const getPhone = () =>
  typeof window !== 'undefined' && typeof window.matchMedia === 'function'
    ? window.matchMedia('(max-width: 760px)').matches
    : false;

function SummaryCard({
  title,
  accentClass,
  summary,
}: {
  title: string;
  accentClass?: string;
  summary: PicksSummary;
}) {
  return (
    <article className="dn-panel pk-summary-card" aria-label={`统计 · ${title}`}>
      <div className="dn-panel-head">
        <h2 className={accentClass}>◆ {title}</h2>
        <span className="dn-panel-sub">
          n={summary.n} · 24h {summary.n_24h}
        </span>
      </div>
      <dl className="pk-summary-metrics">
        <div>
          <dt>选出数 (n)</dt>
          <dd>{summary.n}</dd>
        </div>
        <div>
          <dt>24h 胜率</dt>
          <dd>{hitRatePercent(summary.hit_rate_24h)}</dd>
        </div>
        <div>
          <dt>平均 24h</dt>
          <dd className={retTone(summary.avg_ret_24h)}>
            {signedPercent(summary.avg_ret_24h)}
          </dd>
        </div>
        <div>
          <dt>相对山寨 24h</dt>
          <dd className={retTone(summary.avg_excess_24h)}>
            {signedPercent(summary.avg_excess_24h)}
          </dd>
        </div>
      </dl>
      <div className="pk-touch-strip">
        <span className="dn-up">tp10 {summary.tp10}</span>
        <span>/</span>
        <span className="dn-down">sl5 {summary.sl5}</span>
        <span>/</span>
        <span className="dn-amber">both {summary.both}</span>
        <span>/</span>
        <span className="dn-muted">none {summary.none}</span>
        {summary.censored > 0 && (
          <>
            <span>·</span>
            <span className="dn-amber">数据不足 {summary.censored}</span>
          </>
        )}
      </div>
    </article>
  );
}

function PaperShortCard({
  data,
  isError,
}: {
  data?: PaperShortSummaryResponse;
  isError: boolean;
}) {
  return (
    <section className="dn-panel pk-paper-short" aria-label="纸面做空观察">
      <div className="dn-panel-head">
        <h2 className="dn-down">◆ 纸面做空观察</h2>
        <span className="dn-panel-sub">
          不进 8 槽位 · 不下单 · 止损 min(H,+20%) / 48h · 复查{' '}
          {data?.review_date ?? '2027-01-25'}
        </span>
      </div>
      {isError ? (
        <p className="dn-empty" role="status">
          纸面做空统计暂不可用
        </p>
      ) : !data ? (
        <p className="dn-empty" role="status">
          加载纸面做空观察…
        </p>
      ) : (
        <div className="pk-ps-grid">
          {data.groups.map(group => (
            <article
              key={group.key}
              className="pk-ps-item"
              aria-label={`纸面做空 · ${group.label}`}
            >
              <div className="pk-ps-head">
                <span className="pk-ps-title">{group.label}</span>
                {group.badge && (
                  <span className="pk-ps-badge">{group.badge}</span>
                )}
              </div>
              <dl className="pk-ps-metrics">
                <div>
                  <dt>样本 (n)</dt>
                  <dd>{group.n}</dd>
                </div>
                <div>
                  <dt>胜率</dt>
                  <dd>{hitRatePercent(group.win_rate)}</dd>
                </div>
                <div>
                  <dt>净均值</dt>
                  <dd className={retTone(group.mean_net)}>
                    {signedPercent(group.mean_net)}
                  </dd>
                </div>
                <div>
                  <dt>超额</dt>
                  <dd className={retTone(group.mean_excess)}>
                    {signedPercent(group.mean_excess)}
                  </dd>
                </div>
              </dl>
              <div className="pk-ps-foot">
                <span>删失 {group.censored}</span>
                {group.skipped > 0 && (
                  <>
                    <span>·</span>
                    <span>跳过≥高点 {group.skipped}</span>
                  </>
                )}
                {group.pending > 0 && (
                  <>
                    <span>·</span>
                    <span>待结 {group.pending}</span>
                  </>
                )}
              </div>
            </article>
          ))}
        </div>
      )}
    </section>
  );
}

function MfeMaeCell({ pick }: { pick: CoinPick }) {
  if (pick.mfe_24h == null && pick.mae_24h == null) {
    return <span className="dn-muted">—</span>;
  }
  return (
    <>
      <span className={retTone(pick.mfe_24h)}>{signedPercent(pick.mfe_24h)}</span>
      <span className="dn-muted"> / </span>
      <span className={retTone(pick.mae_24h)}>{signedPercent(pick.mae_24h)}</span>
    </>
  );
}

function PicksTable({ picks }: { picks: CoinPick[] }) {
  return (
    <div className="pk-table-wrap">
      <table className="pk-table" aria-label="选币历史记录">
        <thead>
          <tr>
            <th>时间 (UTC)</th>
            <th>币种</th>
            <th>方向</th>
            <th>规则</th>
            <th>AI 理由</th>
            <th className="is-num">入场价</th>
            <th className="is-num">1h</th>
            <th className="is-num">4h</th>
            <th className="is-num">24h</th>
            <th className="is-num">相对山寨</th>
            <th className="is-num">最大顺/逆</th>
            <th className="is-num">首触</th>
          </tr>
        </thead>
        <tbody>
          {picks.map(item => {
            const touch = firstTouchInfo(item);
            const ai = pickAiText(item);
            const entryTitle =
              item.entry_price == null && item.price_at_pick != null
                ? `选出时参考价 ${price(item.price_at_pick)}（等待最终入场价）`
                : undefined;
            return (
              <tr key={item.id}>
                <td className="pk-col-time">{formatUtcShort(item.picked_at)}</td>
                <td>
                  <span className="pk-coin-cell">
                    <Link
                      className="pk-coin-link"
                      to={`/markets/${encodeURIComponent(item.symbol)}`}
                    >
                      {coin(item.symbol)}
                    </Link>
                    {isHypothesisTrack(item.rules_version) && (
                      <span className="pk-hyp-chip">假设</span>
                    )}
                  </span>
                </td>
                <td>
                  <span
                    className={`dn-pick-dir ${item.direction === 'long' ? 'is-long' : 'is-short'}`}
                  >
                    {item.direction === 'long' ? '多' : '空'}
                  </span>
                </td>
                <td className="pk-rules-cell">
                  <div className="dn-pick-tags">
                    {item.rule_reasons.length > 0 ? (
                      item.rule_reasons.map(tag => (
                        <span key={tag} className="dn-pick-tag">
                          {tag}
                        </span>
                      ))
                    ) : (
                      <span className="dn-muted">—</span>
                    )}
                  </div>
                </td>
                <td className="pk-ai-cell">
                  <span
                    className={`pk-ai-ellipsis${ai.muted ? ' is-muted' : ''}`}
                    title={item.ai_reason ?? undefined}
                  >
                    {ai.text}
                  </span>
                </td>
                <td className="is-num" title={entryTitle}>
                  {price(item.entry_price)}
                </td>
                <td className={`is-num ${retTone(item.ret_1h)}`}>
                  {signedPercent(item.ret_1h)}
                </td>
                <td className={`is-num ${retTone(item.ret_4h)}`}>
                  {signedPercent(item.ret_4h)}
                </td>
                <td className={`is-num ${retTone(item.ret_24h)}`}>
                  {signedPercent(item.ret_24h)}
                </td>
                <td className={`is-num ${retTone(item.excess_24h)}`}>
                  {signedPercent(item.excess_24h)}
                </td>
                <td className="is-num">
                  <MfeMaeCell pick={item} />
                </td>
                <td className="is-num">
                  <span className={touch.className}>{touch.label}</span>
                </td>
              </tr>
            );
          })}
        </tbody>
      </table>
    </div>
  );
}

function PicksCards({ picks }: { picks: CoinPick[] }) {
  return (
    <div className="pk-cards" aria-label="选币历史记录">
      {picks.map(item => {
        const touch = firstTouchInfo(item);
        const ai = pickAiText(item);
        return (
          <article key={item.id} className="pk-card">
            <div className="pk-card-head">
              <div className="pk-card-left">
                <span
                  className={`dn-pick-dir ${item.direction === 'long' ? 'is-long' : 'is-short'}`}
                >
                  {item.direction === 'long' ? '多' : '空'}
                </span>
                <Link
                  className="pk-coin-link"
                  to={`/markets/${encodeURIComponent(item.symbol)}`}
                >
                  {coin(item.symbol)}
                </Link>
                {isHypothesisTrack(item.rules_version) && (
                  <span className="pk-hyp-chip">假设</span>
                )}
                <span className={touch.className}>{touch.label}</span>
              </div>
              <span className="pk-card-time">
                {formatUtcShort(item.picked_at)} UTC
              </span>
            </div>
            {item.rule_reasons.length > 0 && (
              <div className="dn-pick-tags">
                {item.rule_reasons.map(tag => (
                  <span key={tag} className="dn-pick-tag">
                    {tag}
                  </span>
                ))}
              </div>
            )}
            <div
              className={`pk-card-ai${ai.muted ? ' is-muted' : ''}`}
              title={item.ai_reason ?? undefined}
            >
              {ai.text}
            </div>
            <dl className="pk-card-grid">
              <div>
                <dt>入场价</dt>
                <dd>{price(item.entry_price)}</dd>
              </div>
              <div>
                <dt>1h</dt>
                <dd className={retTone(item.ret_1h)}>{signedPercent(item.ret_1h)}</dd>
              </div>
              <div>
                <dt>4h</dt>
                <dd className={retTone(item.ret_4h)}>{signedPercent(item.ret_4h)}</dd>
              </div>
              <div>
                <dt>24h</dt>
                <dd className={retTone(item.ret_24h)}>{signedPercent(item.ret_24h)}</dd>
              </div>
              <div>
                <dt>相对山寨</dt>
                <dd className={retTone(item.excess_24h)}>
                  {signedPercent(item.excess_24h)}
                </dd>
              </div>
              <div>
                <dt>最大顺/逆</dt>
                <dd>
                  <MfeMaeCell pick={item} />
                </dd>
              </div>
            </dl>
          </article>
        );
      })}
    </div>
  );
}

export default function Picks() {
  const [days, setDays] = useState<PickHistoryDays>(14);
  const [searchParams, setSearchParams] = useSearchParams();
  const track = parsePickTrack(searchParams.get('track'));
  const isHypothesis = isHypothesisTrack(track);
  const isPhone = useSyncExternalStore(subscribePhone, getPhone, () => false);
  const { data, isPending, isError } = usePicksHistory(days, track);
  const paperShortQuery = usePaperShortSummary();

  const tracks = data?.tracks?.length ? data.tracks : PICK_TRACKS;
  const activeTrackMeta = tracks.find(item => item.rules_version === track);
  const isStopped =
    activeTrackMeta?.active === false
    || track === 'h1-funding'
    || track === 'h2-squeeze'
    || track === 'h3-bico';
  const summaryAll = data?.summary.all ?? EMPTY_SUMMARY;
  const summaryLong = data?.summary.long ?? EMPTY_SUMMARY;
  const summaryShort = data?.summary.short ?? EMPTY_SUMMARY;
  const picks = data?.picks ?? [];

  const selectTrack = (next: PickTrack) => {
    const nextParams = new URLSearchParams(searchParams);
    if (next === 'r1') {
      nextParams.delete('track');
    } else {
      nextParams.set('track', next);
    }
    setSearchParams(nextParams, { replace: true });
  };

  return (
    <div className="picks-page desk-neon">
      <header className="dn-header">
        <div className="dn-brand">
          <div className="dn-logo" aria-hidden="true">
            SP
          </div>
          <div>
            <h1 className="dn-title">选币记录</h1>
            <div className="dn-subtitle">
              AGENT JOURNAL · 仅记录，不下单 · {track}
            </div>
          </div>
        </div>
        <div className="pk-controls">
          <Link to="/desk" className="pk-back-link">
            ← 交易台
          </Link>
          <div className="pk-days-group" role="radiogroup" aria-label="时间范围">
            {PICK_DAYS_OPTIONS.map(option => (
              <button
                key={option}
                type="button"
                role="radio"
                aria-checked={days === option}
                className="pk-day-btn"
                onClick={() => setDays(option)}
              >
                {option} 天
              </button>
            ))}
          </div>
        </div>
      </header>

      {isError && (
        <div className="dn-alert" role="alert">
          选币记录加载失败
        </div>
      )}

      <div className="pk-body">
        <div className="pk-track-bar" role="radiogroup" aria-label="规则轨道">
          {tracks.map(item => {
            const stopped = item.active === false;
            const classes = [
              'pk-track-btn',
              item.kind === 'hypothesis' ? 'is-hypothesis' : '',
              stopped ? 'is-stopped' : '',
            ]
              .filter(Boolean)
              .join(' ');
            return (
              <button
                key={item.rules_version}
                type="button"
                role="radio"
                aria-checked={track === item.rules_version}
                className={classes}
                onClick={() => selectTrack(item.rules_version)}
              >
                {item.label}
              </button>
            );
          })}
        </div>

        {isStopped ? (
          <p className="pk-hyp-note is-stopped">{stoppedTrackNote(track)}</p>
        ) : isHypothesis ? (
          <p className="pk-hyp-note">{HYPOTHESIS_NOTE}</p>
        ) : null}

        <p className="pk-note">{PICKS_NOTE}</p>

        <section className="pk-summary-grid" aria-label="统计汇总">
          <SummaryCard title="全部" summary={summaryAll} />
          <SummaryCard title="做多" accentClass="dn-up" summary={summaryLong} />
          <SummaryCard title="做空" accentClass="dn-down" summary={summaryShort} />
        </section>

        <PaperShortCard
          data={paperShortQuery.data}
          isError={paperShortQuery.isError}
        />

        <section className="dn-panel" aria-label="选币明细">
          <div className="dn-panel-head">
            <h2>◆ 历史明细 · 近 {days} 天</h2>
            <span className="dn-panel-sub">
              {picks.length} 条 · 仅记录，不下单
            </span>
          </div>
          {isError ? (
            <p className="dn-empty" role="alert">
              选币记录加载失败
            </p>
          ) : isPending && !data ? (
            <p className="dn-empty" role="status">
              加载选币记录…
            </p>
          ) : picks.length === 0 ? (
            <p className="dn-empty">近 {days} 天暂无选币记录</p>
          ) : isPhone ? (
            <PicksCards picks={picks} />
          ) : (
            <PicksTable picks={picks} />
          )}
        </section>
      </div>
    </div>
  );
}
