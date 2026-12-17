import { Fragment, useState } from 'react';
import { useQuery } from '@tanstack/react-query';
import * as Tooltip from '@radix-ui/react-tooltip';
import { errorMessage } from '../api';
import { shortTime } from '../format';
import { m2Http } from '../m2';
import { useContainerWidth } from '../signal/layout';
import { Tip } from '../signal/Value';
import {
  BANDS,
  DAY_CHOICES,
  NARROW_WIDTH,
  PHONE_WIDTH,
  WAITING,
  aucText,
  countText,
  dayLabel,
  emptyLive,
  metricColumns,
  rateText,
  recallLine,
  thinSample,
  type BandStats,
  type Days,
  type FoldAuc,
  type LiveModel,
  type LiveReport,
  type MetricColumn,
  type MetricKey,
  type ModelKind,
  type OpportunityModel,
  type PrecisionSlice,
} from '../signal/opportunityModel';
import '../signal/tokens.css';
import '../signal/signal.css';
import '../signal/opportunityModel.css';

const KINDS: { id: ModelKind; label: string }[] = [
  { id: 'up', label: '大波动关注（非做多方向）' },
  { id: 'move', label: '大波动模型' },
];
const PICKS: { id: 'top1' | 'top3' | 'top10'; label: string }[] = [
  { id: 'top1', label: '前 1 名' },
  { id: 'top3', label: '前 3 名' },
  { id: 'top10', label: '前 10 名' },
];

function foldTitle(folds: FoldAuc[]): string {
  if (!folds.length) return '无分折结果';
  return folds.map(fold => {
    const start = fold.start ? shortTime(fold.start) : '—';
    const end = fold.end ? shortTime(fold.end) : '—';
    const tested = fold.test == null ? '—' : String(fold.test);
    return `${start} → ${end} · AUC ${aucText(fold.auc)} · 检验 ${tested}`;
  }).join('\n');
}

function metricOf(band: BandStats | undefined, key: MetricKey): number | null {
  const value = band?.[key];
  return typeof value === 'number' && Number.isFinite(value) ? value : null;
}

function findBand(bands: BandStats[], id: string): BandStats | undefined {
  return bands.find(band => band.band === id);
}

function activeKind(catalog: OpportunityModel[], kind: ModelKind): ModelKind {
  if (catalog.some(model => model.kind === kind)) return kind;
  if (catalog.some(model => model.kind === 'up')) return 'up';
  if (catalog.some(model => model.kind === 'move')) return 'move';
  return kind;
}

function classes(...names: Array<string | false | null | undefined>): string | undefined {
  const value = names.filter((name): name is string => Boolean(name)).join(' ');
  return value || undefined;
}

function LiveValue({ value, count, labelled, note = false }: { value: number | null; count: number | null; labelled: number; note?: boolean }) {
  if (labelled === 0) return <span className="om-muted">—</span>;
  if (!thinSample(count, labelled)) return <span className="om-num">{rateText(value)}</span>;
  return <span className="om-thin om-num">{rateText(value)}{note ? <small className="om-thin-note">样本不足 {count ?? 0}</small> : null}</span>;
}

function LiveCount({ count, labelled }: { count: number | null; labelled: number }) {
  if (labelled === 0) return <span className="om-muted">—</span>;
  const text = countText(count);
  return <span className={thinSample(count, labelled) ? 'om-thin om-num' : 'om-num'}>{text}</span>;
}

function RateCells({ band, columns, labelled, live }: {
  band: BandStats | undefined; columns: MetricColumn[]; labelled: number; live: boolean;
}) {
  const count = band?.count ?? null;
  return <>
    {columns.map((column, index) => {
      const text = rateText(metricOf(band, column.key));
      return <td key={column.key} className={classes(column.focus && 'om-focus', 'om-metric', live && index === 0 && 'om-split')}>{live
        ? <LiveValue value={metricOf(band, column.key)} count={count} labelled={labelled} note={column.focus} />
        : <span className="om-num">{text}</span>}</td>;
    })}
    <td className="om-metric">{live ? <LiveCount count={count} labelled={labelled} /> : <span className="om-num">{countText(count)}</span>}</td>
  </>;
}

function BandTable({ model, live, columns }: { model: OpportunityModel; live: LiveModel; columns: MetricColumn[] }) {
  const rows = [
    ...BANDS.map(band => ({
      label: band.label,
      back: findBand(model.backtest.bands, band.id),
      scored: findBand(live.bands, band.id),
    })),
    { label: '全部（基准）', back: model.backtest.base, scored: live.base },
  ];
  return <div className="om-table-wrap"><table className="om-table">
    <thead>
      <tr><th rowSpan={2}>档位</th><th className="om-group" colSpan={columns.length + 1}>回测</th><th className="om-group om-split" colSpan={columns.length + 1}>实测</th></tr>
      <tr>{['回测', '实测'].map(group => <Fragment key={group}>{columns.map((column, index) => <th key={`${group}-${column.key}`} className={classes('om-metric', group === '实测' && index === 0 && 'om-split')}>{column.label}</th>)}<th className="om-metric">样本</th></Fragment>)}</tr>
    </thead>
    <tbody>
      {rows.map(row => <tr key={row.label}>
        <th scope="row">{row.label}</th>
        <RateCells band={row.back} columns={columns} labelled={live.labelled_hours} live={false} />
        <RateCells band={row.scored} columns={columns} labelled={live.labelled_hours} live />
      </tr>)}
    </tbody>
  </table></div>;
}

function BandCards({ model, live, columns }: { model: OpportunityModel; live: LiveModel; columns: MetricColumn[] }) {
  const target = columns.find(column => column.focus) ?? columns[0];
  const rest = columns.filter(column => column !== target);
  const rows = [
    ...BANDS.map(band => ({
      label: band.label,
      back: findBand(model.backtest.bands, band.id),
      scored: findBand(live.bands, band.id),
    })),
    { label: '全部（基准）', back: model.backtest.base, scored: live.base },
  ];
  return <div className="om-cards">{rows.map(row => {
    const backCount = row.back?.count ?? null;
    const liveCount = row.scored?.count ?? null;
    const pending = live.labelled_hours === 0;
    const liveThin = thinSample(liveCount, live.labelled_hours);
    const liveRate = pending ? '—' : rateText(metricOf(row.scored, target.key));
    const liveSample = pending ? '—' : liveThin ? `样本不足 ${liveCount ?? 0}` : `样本 ${countText(liveCount)}`;
    return <article key={row.label} className="om-card sg-panel">
      <h3>{row.label}</h3>
      <div className="om-card-pair">
        <div><span>回测 · {target.label}</span><strong className="om-focus om-num">{rateText(metricOf(row.back, target.key))}</strong><small className="om-muted">样本 {countText(backCount)}</small></div>
        <div><span>实测 · {target.label}</span><strong className={classes('om-focus', 'om-num', (liveThin || pending) && 'om-thin')}>{liveRate}</strong><small className={liveThin ? 'om-thin' : 'om-muted'}>{liveSample}</small></div>
      </div>
      <dl className="om-card-lines">{rest.map(column => <div key={column.key} className="om-card-line">
        <dt>{column.label}</dt>
        <dd>回测 {rateText(metricOf(row.back, column.key))} · 实测 <LiveValue value={metricOf(row.scored, column.key)} count={liveCount} labelled={live.labelled_hours} /></dd>
      </div>)}</dl>
    </article>;
  })}</div>;
}

function DailyChart({ points, phone }: { points: LiveModel['daily']; phone: boolean }) {
  const [hover, setHover] = useState<number | null>(null);
  if (!points.length) return <p className="om-waiting">{WAITING}</p>;
  const finite = points.flatMap(point => [point.top10_rate, point.base_rate]).filter((value): value is number => value != null && Number.isFinite(value));
  const max = Math.max(0.05, ...finite);
  const barsHeight = phone ? 116 : 156;
  const inner = barsHeight - 1;
  const step = points.length > 16 ? 5 : points.length > 8 ? 2 : 1;
  const heightOf = (rate: number | null) => {
    if (rate == null || !Number.isFinite(rate) || rate <= 0) return 0;
    return Math.max(1, Math.round((rate / max) * inner));
  };
  const hovered = hover == null ? null : points[hover] ?? null;
  return <div className="om-chart">
    <div className="om-plot">
      <div className="om-ylabels" style={{ height: barsHeight }}><span>{rateText(max)}</span><span>{rateText(max / 2)}</span><span>0.0%</span></div>
      <div className="om-stage">
        <div className="om-bars" style={{ height: barsHeight }}>
          <span className="om-gridline om-gridline-max" />
          <span className="om-gridline om-gridline-mid" />
          {points.map((point, index) => <button key={point.day} type="button" className="om-day" data-day={point.day} aria-label={`${point.day} 前 10 名 ${rateText(point.top10_rate)}`} onMouseEnter={() => setHover(index)} onMouseLeave={() => setHover(null)} onFocus={() => setHover(index)} onBlur={() => setHover(null)}>
            <span className="om-bar om-bar-top" style={{ height: heightOf(point.top10_rate) }} />
            <span className="om-bar om-bar-base" style={{ height: heightOf(point.base_rate) }} />
          </button>)}
          {hovered && <div className="om-tip sg-panel" role="tooltip">
            <strong>{hovered.day}</strong>
            <span>前 10 名 {rateText(hovered.top10_rate)} · {hovered.top10_count} 条</span>
            <span>基准 {rateText(hovered.base_rate)} · {hovered.base_count} 条</span>
            <span>已有结果 {hovered.labelled_rows} 条</span>
          </div>}
        </div>
        <div className="om-xlabels">
          {points.map((point, index) => <span key={point.day}>{index % step === 0 || index === points.length - 1 ? dayLabel(point.day) : ''}</span>)}
        </div>
      </div>
    </div>
    <p className="om-legend"><span><i className="om-swatch om-swatch-top" />前 10 名命中率</span><span><i className="om-swatch om-swatch-base" />基准</span></p>
    <div className="sg-sr-only"><table>
      <caption>每日实测</caption>
      <thead><tr><th>日期</th><th>前 10 名命中率</th><th>前 10 名样本</th><th>基准</th><th>基准样本</th><th>已有结果</th></tr></thead>
      <tbody>{points.map(point => <tr key={point.day}>
        <th scope="row">{point.day}</th>
        <td>{rateText(point.top10_rate)}</td><td>{point.top10_count}</td>
        <td>{rateText(point.base_rate)}</td><td>{point.base_count}</td>
        <td>{point.labelled_rows}</td>
      </tr>)}</tbody>
    </table></div>
  </div>;
}

function Tile({ label, scored, back }: { label: string; scored: PrecisionSlice; back: PrecisionSlice }) {
  return <article className="om-tile sg-panel">
    <span>{label}</span>
    <strong className="om-num">{rateText(scored.rate)}</strong>
    <small>回测 {rateText(back.rate)}</small>
    <small>基准 {rateText(scored.base)}</small>
    <small>样本 {scored.hours ?? 0} 小时</small>
  </article>;
}

function Header({ model, live, kind, days, catalog, onKind, onDays }: {
  model: OpportunityModel;
  live: LiveModel | null;
  kind: ModelKind;
  days: Days;
  catalog: OpportunityModel[];
  onKind: (kind: ModelKind) => void;
  onDays: (days: Days) => void;
}) {
  const folds = foldTitle(model.backtest.fold_auc);
  const progress = live ? `${live.labelled_hours} 小时已有结果 · ${live.pending_rows} 条等待中` : '加载实测…';
  return <header className="om-head sg-panel">
    <div className="om-segment" role="radiogroup" aria-label="模型">{KINDS.map(item => <button key={item.id} type="button" role="radio" aria-checked={kind === item.id} disabled={!catalog.some(row => row.kind === item.id)} onClick={() => onKind(item.id)}>{item.label}</button>)}</div>
    <div className="om-facts">
      <span className="om-fact"><span className="om-fact-label">版本</span><span className="om-version">{model.version}</span></span>
      <span className="om-fact"><span className="om-fact-label">训练数据</span><span>{shortTime(model.trained_from)} → {shortTime(model.trained_until)}</span></span>
      <span className="om-fact"><span className="om-fact-label">回测准确度</span><Tip reason={folds}><span className="om-auc" tabIndex={0} title={folds}>{aucText(model.backtest.auc)}</span></Tip></span>
      <span className="om-fact"><span className="om-fact-label">实测进度</span><span>{progress}</span></span>
    </div>
    <div className="om-days om-segment" role="radiogroup" aria-label="实测窗口">{DAY_CHOICES.map(value => <button key={value} type="button" role="radio" aria-checked={days === value} onClick={() => onDays(value)}>{value} 天</button>)}</div>
  </header>;
}

export default function OpportunityModel() {
  const { containerRef, width } = useContainerWidth();
  const [kind, setKind] = useState<ModelKind>('up');
  const [days, setDays] = useState<Days>(7);
  const models = useQuery({
    queryKey: ['opportunity-model', 'models'],
    queryFn: async ({ signal }) => (await m2Http.get<OpportunityModel[]>('/opportunity-model/models', { signal })).data,
  });
  const live = useQuery({
    queryKey: ['opportunity-model', 'live', days],
    queryFn: async ({ signal }) => (await m2Http.get<LiveReport>('/opportunity-model/live', { signal, params: { days } })).data,
  });
  const phone = width != null && width < PHONE_WIDTH;
  const narrow = width != null && width < NARROW_WIDTH;
  const className = `sg om-page${phone ? ' om-phone' : ''}${narrow ? ' om-narrow' : ''}`;
  const catalog = models.data ?? [];
  const failed = models.isError || (catalog.length > 0 && live.isError);
  const chosenKind = activeKind(catalog, kind);
  const model = catalog.find(item => item.kind === chosenKind) ?? catalog[0];

  let body = <p className="sg-panel om-loading" role="status" aria-label="加载回测与实测">加载回测与实测…</p>;
  if (failed) {
    body = <div className="sg-panel om-error" role="alert"><p>{errorMessage(models.error ?? live.error)}</p><button className="sg-button" type="button" onClick={() => { void models.refetch(); void live.refetch(); }}>重试</button></div>;
  } else if (models.isSuccess && catalog.length === 0) {
    body = <p className="om-empty">暂无已激活的模型</p>;
  } else if (model && live.isPending) {
    body = <><Header model={model} live={null} kind={chosenKind} days={days} catalog={catalog} onKind={setKind} onDays={setDays} /><p className="sg-panel om-loading" role="status" aria-label="加载实测">加载实测…</p></>;
  } else if (model && live.isSuccess) {
    const scored = live.data.models.find(item => item.version === model.version) ?? emptyLive(model);
    const columns = metricColumns(model.kind);
    const waiting = scored.labelled_hours === 0;
    body = <>
      <Header model={model} live={scored} kind={chosenKind} days={days} catalog={catalog} onKind={setKind} onDays={setDays} />
      <section className="om-section" aria-label="排名档位命中率"><h2>排名档位命中率</h2>{phone
        ? <BandCards model={model} live={scored} columns={columns} />
        : <BandTable model={model} live={scored} columns={columns} />}</section>
      <section className="om-section" aria-label="每小时前 N 名"><h2>每小时前 N 名</h2>{waiting ? <p className="om-waiting">{WAITING}</p> : <div className="om-tiles">{PICKS.map(pick => <Tile key={pick.id} label={pick.label} scored={scored.precision[pick.id]} back={model.backtest.precision[pick.id]} />)}</div>}</section>
      <section className="om-section" aria-label="每日实测"><h2>每日实测</h2><DailyChart points={waiting ? [] : scored.daily} phone={phone} /></section>
      <section className="om-section om-recall-panel sg-panel" aria-label="异动提前识别"><h2>异动提前识别</h2><div className="om-recall"><p>{recallLine('回测', model.backtest.mover_recall)}</p><p>{recallLine('实测', scored.mover_recall)}</p></div></section>
      <details className="om-method"><summary>回测方法</summary><p>每小时用当时已有数据给每个币算 24 项指标并在全市场排名；结果看之后 24 小时；按周滚动，只用之前的数据训练，检验下一周；命中率只来自检验期；实测为上线后真实评分 24 小时后的结果。</p></details>
      <p className="om-footer">仅供研究，不构成交易建议。</p>
    </>;
  }

  return <Tooltip.Provider delayDuration={180}><div className={className} ref={containerRef} data-layout={phone ? 'phone' : 'desktop'}><h1>机会模型 · 回测与实测</h1>{body}</div></Tooltip.Provider>;
}
