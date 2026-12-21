import { useEffect, useState, useSyncExternalStore } from 'react';
import { Link } from 'react-router-dom';
import type {
  CaseBasisStats,
  CaseSideSummary,
  CaseSignalsSummaryResponse,
  JevV3ArmStats,
  PaperShortSummaryResponse,
  PickSlotItem,
  PickSlotsResponse,
} from '../types';
import { coin, price, signedPercent } from './deskData';
import {
  DEFAULT_JEV_POOL_CAP,
  elapsedMinutesSince,
  formatHeldMinutes,
  formatProbPct,
  isCandidateJevVisible,
  slotCaseChip,
  slotSourceKey,
  slotSourceLabel,
  slotTooltip,
  usePickSlots,
} from './slotsData';
import {
  hitRatePercent,
  retTone,
  useCaseSignalsSummary,
  usePaperShortSummary,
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

function CandidatePoolTable({
  slots,
  jevCap,
  nowMs,
}: {
  slots: PickSlotItem[];
  jevCap: number;
  nowMs: number;
}) {
  return (
    <div className="pk-pool-scroll">
      <div className="pk-table-wrap">
        <table className="pk-table pk-pool-table" aria-label="候选池列表">
          <thead>
            <tr>
              <th>#</th>
              <th>币种</th>
              <th>方向</th>
              <th>规则 / 提示</th>
              <th className="is-num">持续</th>
              <th className="is-num">现价</th>
              <th className="is-num">规则以来</th>
              <th className="is-num">止损</th>
              <th className="is-num">Jev</th>
            </tr>
          </thead>
          <tbody>
            {slots.map((slot, index) => {
              const rank = slot.slot_index || index + 1;
              const isShort = slot.direction === 'short';
              const jevVisible = isCandidateJevVisible(slot, index, jevCap);
              const srcKey = slotSourceKey(slot.source);
              const caseChip = slotCaseChip(slot);
              const jevProb = slot.jev_tp_prob ?? slot.jev_prob;
              const tip = slotTooltip(slot);
              const held = formatHeldMinutes(elapsedMinutesSince(slot.entered_at, nowMs));
              return (
                <tr
                  key={`${rank}-${slot.symbol}-${slot.direction}`}
                  className={`pk-pool-row ${isShort ? 'is-short' : 'is-long'}${slot.jev_chosen ? ' is-jev' : ''}${!jevVisible ? ' is-beyond-jev' : ''}`}
                  title={tip || undefined}
                >
                  <td className="pk-col-rank">#{rank}</td>
                  <td>
                    <span className="pk-coin-cell">
                      <Link
                        className="pk-coin-link"
                        to={`/markets/${encodeURIComponent(slot.symbol)}`}
                      >
                        {coin(slot.symbol)}
                      </Link>
                    </span>
                  </td>
                  <td>
                    <span className={`dn-pick-dir ${isShort ? 'is-short' : 'is-long'}`}>
                      {isShort ? '空' : '多'}
                    </span>
                  </td>
                  <td className="pk-rules-cell">
                    <div className="dn-pick-tags">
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
                  </td>
                  <td className="is-num pk-col-since">{held}</td>
                  <td className="is-num">{price(slot.current_price)}</td>
                  <td className={`is-num ${retTone(slot.ret_since_entry)}`}>
                    {signedPercent(slot.ret_since_entry)}
                  </td>
                  <td
                    className="is-num"
                    title={
                      isShort && slot.ref_high != null
                        ? `参考高点 ${price(slot.ref_high)}`
                        : undefined
                    }
                  >
                    {isShort && slot.stop_price != null ? price(slot.stop_price) : '—'}
                  </td>
                  <td className="is-num">
                    {slot.jev_chosen ? (
                      <span
                        className="dn-jev-star"
                        title={`Jev 选中 · 净正概率 ${formatProbPct(slot.jev_tp_prob)}`}
                      >
                        ★ {formatProbPct(jevProb)}
                      </span>
                    ) : slot.held ? (
                      <span className="dn-jev-unseen">已持仓</span>
                    ) : slot.thin_book ? (
                      <span className="dn-jev-unseen">盘口太薄</span>
                    ) : slot.not_listed ? (
                      <span className="dn-jev-unseen">账户无此合约</span>
                    ) : !jevVisible ? (
                      <span className="dn-jev-unseen">Jev 未看</span>
                    ) : (
                      <span className="dn-muted">—</span>
                    )}
                  </td>
                </tr>
              );
            })}
          </tbody>
        </table>
      </div>
    </div>
  );
}

function CandidatePoolCards({
  slots,
  jevCap,
  nowMs,
}: {
  slots: PickSlotItem[];
  jevCap: number;
  nowMs: number;
}) {
  return (
    <div className="pk-pool-scroll">
      <div className="pk-cards" aria-label="候选池列表">
        {slots.map((slot, index) => {
          const rank = slot.slot_index || index + 1;
          const isShort = slot.direction === 'short';
          const jevVisible = isCandidateJevVisible(slot, index, jevCap);
          const srcKey = slotSourceKey(slot.source);
          const caseChip = slotCaseChip(slot);
          const jevProb = slot.jev_tp_prob ?? slot.jev_prob;
          const tip = slotTooltip(slot);
          const held = formatHeldMinutes(elapsedMinutesSince(slot.entered_at, nowMs));
          return (
            <article
              key={`${rank}-${slot.symbol}-${slot.direction}`}
              className={`pk-card pk-pool-card ${isShort ? 'is-short' : 'is-long'}${slot.jev_chosen ? ' is-jev' : ''}${!jevVisible ? ' is-beyond-jev' : ''}`}
              title={tip || undefined}
            >
              <div className="pk-card-head">
                <div className="pk-card-left">
                  <span className="dn-slot-num">#{rank}</span>
                  <span className={`dn-pick-dir ${isShort ? 'is-short' : 'is-long'}`}>
                    {isShort ? '空' : '多'}
                  </span>
                  <Link
                    className="pk-coin-link"
                    to={`/markets/${encodeURIComponent(slot.symbol)}`}
                  >
                    {coin(slot.symbol)}
                  </Link>
                  {slot.jev_chosen && (
                    <span
                      className="dn-jev-star"
                      title={`Jev 选中 · 净正概率 ${formatProbPct(slot.jev_tp_prob)}`}
                    >
                      ★ {formatProbPct(jevProb)}
                    </span>
                  )}
                  {slot.held ? (
                    <span className="dn-jev-unseen">已持仓</span>
                  ) : slot.thin_book ? (
                    <span className="dn-jev-unseen">盘口太薄</span>
                  ) : slot.not_listed ? (
                    <span className="dn-jev-unseen">账户无此合约</span>
                  ) : !jevVisible ? (
                    <span className="dn-jev-unseen">Jev 未看</span>
                  ) : null}
                </div>
                <span className="pk-card-time">{held}</span>
              </div>
              <div className="dn-pick-tags">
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
              <dl className="pk-card-grid">
                <div>
                  <dt>现价</dt>
                  <dd>{price(slot.current_price)}</dd>
                </div>
                <div>
                  <dt>规则以来</dt>
                  <dd className={retTone(slot.ret_since_entry)}>
                    {signedPercent(slot.ret_since_entry)}
                  </dd>
                </div>
                <div>
                  <dt>止损</dt>
                  <dd>{isShort && slot.stop_price != null ? price(slot.stop_price) : '—'}</dd>
                </div>
                <div>
                  <dt>Jev</dt>
                  <dd>
                    {slot.jev_chosen
                      ? `★ ${formatProbPct(jevProb)}`
                      : !jevVisible
                        ? 'Jev 未看'
                        : '已查看'}
                  </dd>
                </div>
              </dl>
            </article>
          );
        })}
      </div>
    </div>
  );
}

function CandidatePoolCard({
  data,
  isError,
  isPhone,
  nowMs,
}: {
  data?: PickSlotsResponse;
  isError: boolean;
  isPhone: boolean;
  nowMs: number;
}) {
  const jevCap = data?.jev_pool_cap ?? DEFAULT_JEV_POOL_CAP;
  const slots = data?.slots ?? [];
  const totalCount = data?.total_candidates ?? slots.length;
  const longCount = slots.filter(slot => slot.direction === 'long').length;
  const shortCount = slots.filter(slot => slot.direction === 'short').length;
  const chosenCount = slots.filter(slot => slot.jev_chosen).length;

  return (
    <section className="dn-panel pk-pool-panel" aria-label="候选池">
      <div className="dn-panel-head">
        <h2>{`◆ 候选池 · ${totalCount} 个 · Jev 看前 ${jevCap}`}</h2>
        <span className="dn-panel-sub">
          {`多 ${longCount} · 空 ${shortCount} · Jev 选中 ${chosenCount}`}
        </span>
      </div>
      {isError ? (
        <p className="dn-empty" role="alert">
          候选池加载失败
        </p>
      ) : !data ? (
        <p className="dn-empty" role="status">
          加载候选池…
        </p>
      ) : slots.length === 0 ? (
        <p className="dn-empty">暂无符合规则的币</p>
      ) : isPhone ? (
        <CandidatePoolCards slots={slots} jevCap={jevCap} nowMs={nowMs} />
      ) : (
        <CandidatePoolTable slots={slots} jevCap={jevCap} nowMs={nowMs} />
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
          T4 / T2 纸面观察 · 止损 min(H,+20%) / 48h · 复查{' '}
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
          纯案例不入池 · T4 可双确认 · k={data?.k ?? 15} · 复查{' '}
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

export default function Picks() {
  const isPhone = useSyncExternalStore(subscribePhone, getPhone, () => false);
  const [nowMs, setNowMs] = useState(() => Date.now());
  useEffect(() => {
    const timer = window.setInterval(() => setNowMs(Date.now()), 30_000);
    return () => window.clearInterval(timer);
  }, []);

  const slotsQuery = usePickSlots();
  const paperShortQuery = usePaperShortSummary();
  const caseSignalsQuery = useCaseSignalsSummary();
  const tradingDisabled = Boolean(
    slotsQuery.data?.trading_disabled || slotsQuery.data?.venue === 'binance',
  );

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
              {tradingDisabled
                ? 'CANDIDATE POOL · 仅供观察 · 交易已停用'
                : 'CANDIDATE POOL · Jev 从全部候选中选 ≤2 个下单'}
            </div>
          </div>
        </div>
        <div className="pk-controls">
          <Link to="/desk" className="pk-back-link">
            ← 交易台
          </Link>
        </div>
      </header>

      <div className="pk-body">
        <CandidatePoolCard
          data={slotsQuery.data}
          isError={slotsQuery.isError}
          isPhone={isPhone}
          nowMs={nowMs}
        />

        <JevV3ScoreboardCard
          data={slotsQuery.data}
          isError={slotsQuery.isError}
        />

        <PaperShortCard
          data={paperShortQuery.data}
          isError={paperShortQuery.isError}
        />

        <CaseSignalsCard
          data={caseSignalsQuery.data}
          isError={caseSignalsQuery.isError}
        />
      </div>
    </div>
  );
}
