import { useState, useSyncExternalStore } from 'react';
import { Link, useSearchParams } from 'react-router-dom';
import type {
  CaseBasisStats,
  CaseSideSummary,
  CaseSignalsSummaryResponse,
  CoinPick,
  JevV3ArmStats,
  PaperShortSummaryResponse,
  PickHistoryDays,
  PickSlotsResponse,
  PickTrack,
  PicksSummary,
  SlotJournalSummaryResponse,
} from '../types';
import { coin, price, signedPercent } from './deskData';
import {
  padToEightSlots,
  slotCaseChip,
  slotSourceKey,
  slotSourceLabel,
  slotTooltip,
  usePickSlots,
} from './slotsData';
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
  useCaseSignalsSummary,
  usePaperShortSummary,
  usePicksHistory,
  useSlotJournalSummary,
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
  badge,
}: {
  title: string;
  accentClass?: string;
  summary: PicksSummary;
  badge?: string;
}) {
  return (
    <article className="dn-panel pk-summary-card" aria-label={`统计 · ${title}`}>
      <div className="dn-panel-head">
        <h2 className={accentClass}>◆ {title}</h2>
        <span className="dn-panel-sub">
          n={summary.n} · 24h {summary.n_24h}
        </span>
      </div>
      {badge && <div className="pk-summary-stopped">{badge}</div>}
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

function LiveSlotBoardCard({
  data,
  isError,
}: {
  data?: PickSlotsResponse;
  isError: boolean;
}) {
  const maxSlots = data?.max_slots ?? 8;
  const maxShort = data?.max_short ?? 4;
  const slots = data?.slots ?? [];
  const padded = padToEightSlots(slots, maxSlots);
  const longCount = slots.filter(slot => slot.direction === 'long').length;
  const shortCount = slots.filter(slot => slot.direction === 'short').length;

  return (
    <section className="dn-panel pk-slot-board" aria-label="实时进场槽位">
      <div className="dn-panel-head">
        <h2>{`◆ 进场槽位 · 多空共 ${maxSlots} 个 · 空最多 ${maxShort}`}</h2>
        <span className="dn-panel-sub">
          {`多 ${longCount} · 空 ${shortCount} / ${maxSlots}`}
        </span>
      </div>
      {isError ? (
        <p className="dn-empty" role="status">
          实时槽位暂不可用
        </p>
      ) : !data ? (
        <p className="dn-empty" role="status">
          加载实时槽位…
        </p>
      ) : (
        <div className="pk-sb-grid">
          {padded.map((slot, idx) => {
            const num = idx + 1;
            if (!slot) {
              return (
                <div key={`pk-slot-empty-${num}`} className="pk-sb-cell is-empty">
                  <span className="dn-slot-num">#{num}</span>
                  <span>空槽</span>
                </div>
              );
            }
            const isShort = slot.direction === 'short';
            const srcKey = slotSourceKey(slot.source);
            const caseChip = slotCaseChip(slot);
            const tip = slotTooltip(slot);
            return (
              <Link
                key={`pk-slot-${slot.slot_index}-${slot.symbol}-${slot.direction}`}
                to={`/markets/${encodeURIComponent(slot.symbol)}`}
                className={`pk-sb-cell ${isShort ? 'is-short' : 'is-long'}`}
                title={tip || undefined}
              >
                <div className="pk-sb-cell-top">
                  <span className="dn-slot-num">#{slot.slot_index}</span>
                  <span className={`dn-pick-dir ${isShort ? 'is-short' : 'is-long'}`}>
                    {isShort ? '空' : '多'}
                  </span>
                  <span className="pk-sb-sym">{coin(slot.symbol)}</span>
                  <span className={`pk-sb-ret ${retTone(slot.ret_since_entry)}`}>
                    {signedPercent(slot.ret_since_entry)}
                  </span>
                </div>
                <div className="pk-sb-cell-tags">
                  {slot.rule_tags.map(tag => (
                    <span
                      key={tag}
                      className={`dn-pick-tag${isShort ? ' is-short-tag' : ' is-long-tag'}`}
                    >
                      {tag}
                    </span>
                  ))}
                  <span className={`dn-slot-source is-source-${srcKey}`}>
                    {slotSourceLabel(srcKey)}
                  </span>
                  {caseChip && (
                    <span className={`dn-slot-case-chip ${caseChip.tone}`}>
                      {caseChip.label}
                    </span>
                  )}
                  {slot.badge && (
                    <span className="dn-slot-badge">{slot.badge}</span>
                  )}
                </div>
              </Link>
            );
          })}
        </div>
      )}
    </section>
  );
}

function JevV3ArmRow({
  label,
  stats,
  minN = 30,
  minDays = 10,
}: {
  label: string;
  stats: JevV3ArmStats;
  minN?: number;
  minDays?: number;
}) {
  const rawN = stats.raw_n ?? stats.n;
  const days = stats.days ?? 0;
  const showBadge =
    stats.sample_insufficient || stats.n < minN || days < minDays;
  return (
    <div className="pk-jev-arm-row">
      <div className="pk-jev-arm-name">
        <span>{label}</span>
        {showBadge && (
          <span className="pk-ps-badge">{stats.badge || '样本不足'}</span>
        )}
      </div>
      <div className="pk-jev-arm-nums">
        <span>
          n={stats.n} · {days} 天
        </span>
        <span className="pk-jev-arm-raw">去重前 {rawN}</span>
        <span>胜率 {hitRatePercent(stats.win_rate)}</span>
        <span className={retTone(stats.mean_net)}>
          净 {signedPercent(stats.mean_net)}
        </span>
        {stats.mean_excess != null && (
          <span className={retTone(stats.mean_excess)}>
            超额 {signedPercent(stats.mean_excess)}
          </span>
        )}
      </div>
    </div>
  );
}

const EMPTY_V3_ARM: JevV3ArmStats = {
  n: 0,
  raw_n: 0,
  days: 0,
  wins: 0,
  win_rate: null,
  mean_net: null,
  mean_alt_net: null,
  mean_excess: null,
  censored: 0,
  skipped: 0,
  sample_insufficient: true,
  badge: '样本不足',
};

function JevV3ScoreboardCard({
  data,
  isError,
}: {
  data?: PickSlotsResponse;
  isError: boolean;
}) {
  const v3 = data?.jev.scoreboard.v3;
  const minN = v3?.min_n ?? 30;
  const minDays = v3?.min_days ?? 10;
  const longArms = v3?.long ?? {
    jev: EMPTY_V3_ARM,
    rule_top2: EMPTY_V3_ARM,
    random2: EMPTY_V3_ARM,
  };
  const shortArms = v3?.short ?? {
    jev: EMPTY_V3_ARM,
    rule_top2: EMPTY_V3_ARM,
    random2: EMPTY_V3_ARM,
    t4_both: EMPTY_V3_ARM,
  };

  return (
    <section className="dn-panel pk-jev-board" aria-label="Jev 影子计分板">
      <div className="dn-panel-head">
        <h2>◆ Jev v3 影子计分板 · 多空分列</h2>
        <span className="dn-panel-sub">
          多：X2 · 空：E1a · 净收益（扣 0.30% 费）· 同币去重（持仓+24h冷却）· 门槛 n ≥ {minN} 且 ≥ {minDays} 天
        </span>
      </div>
      {isError ? (
        <p className="dn-empty" role="status">
          Jev 影子计分板暂不可用
        </p>
      ) : !data ? (
        <p className="dn-empty" role="status">
          加载 Jev 影子计分板…
        </p>
      ) : (
        <div className="pk-sj-grid">
          <article className="pk-ps-item" aria-label="Jev v3 多头计分板">
            <div className="pk-ps-head">
              <span className="pk-ps-title dn-up">多 · X2（止损 −10% + 见顶 + 48h）</span>
            </div>
            <div className="pk-jev-arms">
              <JevV3ArmRow label="Jev" stats={longArms.jev} minN={minN} minDays={minDays} />
              <JevV3ArmRow label="规则前 2" stats={longArms.rule_top2} minN={minN} minDays={minDays} />
              <JevV3ArmRow label="随机 2" stats={longArms.random2} minN={minN} minDays={minDays} />
            </div>
          </article>

          <article className="pk-ps-item" aria-label="Jev v3 空头计分板">
            <div className="pk-ps-head">
              <span className="pk-ps-title dn-down">空 · E1a（止损 min(高点,+20%) + 48h）</span>
            </div>
            <div className="pk-jev-arms">
              <JevV3ArmRow label="Jev" stats={shortArms.jev} minN={minN} minDays={minDays} />
              <JevV3ArmRow label="规则前 2" stats={shortArms.rule_top2} minN={minN} minDays={minDays} />
              <JevV3ArmRow label="随机 2" stats={shortArms.random2} minN={minN} minDays={minDays} />
              <JevV3ArmRow
                label="T4 双确认"
                stats={shortArms.t4_both ?? EMPTY_V3_ARM}
                minN={minN}
                minDays={minDays}
              />
            </div>
          </article>
        </div>
      )}
    </section>
  );
}

function SlotJournalCard({
  data,
  isError,
}: {
  data?: SlotJournalSummaryResponse;
  isError: boolean;
}) {
  const x2 = data?.x2;
  const legacy = data?.legacy_24h;
  return (
    <section className="dn-panel pk-slot-journal" aria-label="做多槽位日志">
      <div className="dn-panel-head">
        <h2 className="dn-up">◆ 做多槽位日志 · X2 实盘口径</h2>
        <span className="dn-panel-sub">
          止损 −10% / 见顶信号离场 / 48h · 无止盈 · 复查{' '}
          {data?.review_date ?? '2027-01-25'}
        </span>
      </div>
      {isError ? (
        <p className="dn-empty" role="status">
          槽位日志统计暂不可用
        </p>
      ) : !data || !x2 || !legacy ? (
        <p className="dn-empty" role="status">
          加载做多槽位日志…
        </p>
      ) : (
        <div className="pk-sj-grid">
          <article className="pk-ps-item" aria-label="槽位 X2 实盘口径">
            <div className="pk-ps-head">
              <span className="pk-ps-title">X2 实盘口径（部署后前瞻）</span>
              {x2.badge && <span className="pk-ps-badge">{x2.badge}</span>}
            </div>
            <dl className="pk-ps-metrics">
              <div>
                <dt>样本 (n)</dt>
                <dd>{x2.n}</dd>
              </div>
              <div>
                <dt>胜率</dt>
                <dd>{hitRatePercent(x2.win_rate)}</dd>
              </div>
              <div>
                <dt>净均值</dt>
                <dd className={retTone(x2.mean_net)}>
                  {signedPercent(x2.mean_net)}
                </dd>
              </div>
              <div>
                <dt>超额</dt>
                <dd className={retTone(x2.mean_excess)}>
                  {signedPercent(x2.mean_excess)}
                </dd>
              </div>
            </dl>
            <div className="pk-sj-baseline">
              <span>{x2.baseline_label}</span>
              {x2.mean_alt_net != null && (
                <span className={retTone(x2.mean_alt_net)}>
                  {signedPercent(x2.mean_alt_net)}
                </span>
              )}
            </div>
            <div className="pk-ps-foot">
              <span>见顶离场 {x2.top_exit_count}</span>
              <span>·</span>
              <span>止损 {x2.sl_count}</span>
              <span>·</span>
              <span>到期 {x2.time_count}</span>
              <span>·</span>
              <span>删失 {x2.censored}</span>
              {x2.pending > 0 && (
                <>
                  <span>·</span>
                  <span>待结 {x2.pending}</span>
                </>
              )}
            </div>
          </article>

          <article className="pk-ps-item" aria-label="槽位既有 24h 口径">
            <div className="pk-ps-head">
              <span className="pk-ps-title">既有 24h / TP10·SL5 口径</span>
              <span className="dn-panel-sub">
                n={legacy.n} · 24h {legacy.n_24h}
              </span>
            </div>
            <dl className="pk-ps-metrics">
              <div>
                <dt>入槽数 (n)</dt>
                <dd>{legacy.n}</dd>
              </div>
              <div>
                <dt>24h 胜率</dt>
                <dd>{hitRatePercent(legacy.hit_rate_24h)}</dd>
              </div>
              <div>
                <dt>平均 24h</dt>
                <dd className={retTone(legacy.avg_ret_24h)}>
                  {signedPercent(legacy.avg_ret_24h)}
                </dd>
              </div>
              <div>
                <dt>相对山寨 24h</dt>
                <dd className={retTone(legacy.avg_excess_24h)}>
                  {signedPercent(legacy.avg_excess_24h)}
                </dd>
              </div>
            </dl>
            <div className="pk-touch-strip">
              <span className="dn-up">tp10 {legacy.tp10}</span>
              <span>/</span>
              <span className="dn-down">sl5 {legacy.sl5}</span>
              <span>/</span>
              <span className="dn-amber">both {legacy.both}</span>
              <span>/</span>
              <span className="dn-muted">none {legacy.none}</span>
              {legacy.censored > 0 && (
                <>
                  <span>·</span>
                  <span className="dn-amber">数据不足 {legacy.censored}</span>
                </>
              )}
            </div>
          </article>
        </div>
      )}
    </section>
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

function CaseBasisBlock({
  label,
  basisKey,
  stats,
}: {
  label: string;
  basisKey: '1m_live' | 'hourly_backfill';
  stats: CaseBasisStats;
}) {
  return (
    <div className="pk-cs-basis" data-basis={basisKey}>
      <div className="pk-cs-basis-head">
        <span className="pk-cs-basis-label">{label}</span>
        {stats.badge && <span className="pk-ps-badge">{stats.badge}</span>}
      </div>
      <dl className="pk-ps-metrics">
        <div>
          <dt>成熟触发 (n)</dt>
          <dd>{stats.matured_fires_n}</dd>
        </div>
        <div>
          <dt>胜率</dt>
          <dd>{hitRatePercent(stats.win_rate)}</dd>
        </div>
        <div>
          <dt>净均值</dt>
          <dd className={retTone(stats.mean_net)}>
            {signedPercent(stats.mean_net)}
          </dd>
        </div>
        <div>
          <dt>超额</dt>
          <dd className={retTone(stats.mean_excess)}>
            {signedPercent(stats.mean_excess)}
          </dd>
        </div>
      </dl>
    </div>
  );
}

function CaseSideBlock({
  title,
  accentClass,
  summary,
}: {
  title: string;
  accentClass: string;
  summary: CaseSideSummary;
}) {
  return (
    <article className="pk-ps-item pk-cs-item" aria-label={`案例相似 · ${title}`}>
      <div className="pk-ps-head">
        <span className={`pk-ps-title ${accentClass}`}>{title}</span>
        <span className="dn-panel-sub">
          已评 {summary.scored_n} · 触发 {summary.fires_n}
        </span>
      </div>
      <div className="pk-cs-bases">
        <CaseBasisBlock
          label="实盘前瞻 (1m_live)"
          basisKey="1m_live"
          stats={summary.live_1m}
        />
        <CaseBasisBlock
          label="历史回填 (hourly_backfill)"
          basisKey="hourly_backfill"
          stats={summary.hourly_backfill}
        />
      </div>
    </article>
  );
}

function CaseSignalsCard({
  data,
  isError,
}: {
  data?: CaseSignalsSummaryResponse;
  isError: boolean;
}) {
  return (
    <section className="dn-panel pk-case-signals" aria-label="案例相似（影子）">
      <div className="dn-panel-head">
        <h2>◆ 案例相似（影子）</h2>
        <span className="dn-panel-sub">
          纯案例不进槽 · T4 可双确认 · k={data?.k ?? 15} · 复查{' '}
          {data?.review_date ?? '2027-01-25'}
        </span>
      </div>
      {isError ? (
        <p className="dn-empty" role="status">
          案例相似统计暂不可用
        </p>
      ) : !data ? (
        <p className="dn-empty" role="status">
          加载案例相似统计…
        </p>
      ) : (
        <div className="pk-sj-grid">
          <CaseSideBlock
            title="做多 · X2 口径"
            accentClass="dn-up"
            summary={data.long}
          />
          <CaseSideBlock
            title="做空 · E1a 口径"
            accentClass="dn-down"
            summary={data.short}
          />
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
  const slotsQuery = usePickSlots();
  const slotJournalQuery = useSlotJournalSummary();
  const paperShortQuery = usePaperShortSummary();
  const caseSignalsQuery = useCaseSignalsSummary();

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
          <SummaryCard
            title="做多"
            accentClass="dn-up"
            summary={summaryLong}
            badge={track === 'r1' ? '上涨模型已停用 · 2026-12-17' : undefined}
          />
          <SummaryCard title="做空" accentClass="dn-down" summary={summaryShort} />
        </section>

        <LiveSlotBoardCard
          data={slotsQuery.data}
          isError={slotsQuery.isError}
        />

        <JevV3ScoreboardCard
          data={slotsQuery.data}
          isError={slotsQuery.isError}
        />

        <SlotJournalCard
          data={slotJournalQuery.data}
          isError={slotJournalQuery.isError}
        />

        <PaperShortCard
          data={paperShortQuery.data}
          isError={paperShortQuery.isError}
        />

        <CaseSignalsCard
          data={caseSignalsQuery.data}
          isError={caseSignalsQuery.isError}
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
