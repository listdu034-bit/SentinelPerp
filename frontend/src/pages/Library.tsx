import { useMemo, useState, type FormEvent } from 'react';
import * as Dialog from '@radix-ui/react-dialog';
import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query';
import { Link, useNavigate, useParams, useSearchParams } from 'react-router-dom';
import { errorMessage } from '../api';
import { m2Http } from '../m2';
import { NarrativeCard, PhaseCompare, RuleChip, RuleTagSummary } from '../signal/caseAnalysis';
import LibraryChart from '../signal/LibraryChart';
import {
  emptyPoints, formError, hours, judgementText, libraryGet, markerNames, markers, minute, percent,
  periodDuration, phaseSummary, phaseWindow, qualityText, suggestedPoints, utcField, utcText, utcValue, windowError,
  type Bounds, type CaseAnalysisView, type CaseDigest, type CaseFields, type LibraryCase, type Marker, type Points, type Preview, type Series,
} from '../signal/library';
import { useContainerWidth } from '../signal/layout';
import { resolveMarket } from '../signal/marketData';
import '../signal/tokens.css';
import '../signal/signal.css';
import '../signal/library.css';

const noCases: LibraryCase[] = [];
const initialFields: CaseFields = { title: '', tags: [], notes: null };

export function CaseList({ cases }: { cases: LibraryCase[] }) {
  const { containerRef, width } = useContainerWidth();
  const phone = width !== null && width < 700;
  const rows = useMemo(() => cases.map(item => {
    const summary = item.summary;
    return {
      id: item.id, symbol: item.symbol, title: item.title,
      window: `${utcText(item.window_start).slice(5)} → ${utcText(item.window_end).slice(5)}`,
      duration: periodDuration(summary.minutes_expected),
      rise: `${percent(summary.rise_pct)} · ${hours(summary.rise_minutes)}`,
      fall: `${percent(summary.fall_pct)} · ${hours(summary.fall_minutes)}`,
      tags: item.tags, source: item, ruleTags: item.rule_tags,
      gaps: summary.gap_minutes ? `${summary.gap_minutes} 分钟` : '完整',
      saved: utcText(item.created_at),
    };
  }), [cases]);
  if (!rows.length) return <section className="sg-panel lib-empty">
    <h2>还没有保存的案例</h2>
    <p>一个山寨币从底部到顶部再回落到底部的完整周期，保存后永久保留，不受 60 天数据保留影响。</p>
    <Link className="sg-button lib-primary" to="/library/new">新建案例</Link>
  </section>;
  return <div ref={containerRef}>
    {!phone ? <div className="lib-table sg-panel"><table aria-label="案例">
      <thead><tr>{['合约', '标题', '周期（UTC）', '底→顶', '顶→底', '标签', 'AI 判断', '规则标签', '数据缺口', '保存时间（UTC）'].map(label => <th key={label} scope="col">{label}</th>)}</tr></thead>
      <tbody>{rows.map(row => <tr key={row.id}>
        <td><span title={row.symbol}>{row.symbol.replace(/-USDT-SWAP$/, '')}</span></td>
        <td><Link className="lib-row-link" to={`/library/${row.id}`}>{row.title}</Link></td>
        <td><span className="lib-period-range">{row.window}</span><span className="lib-muted">{row.duration}</span></td>
        <td className="lib-num">{row.rise}</td><td className="lib-num">{row.fall}</td><td><Tags tags={row.tags}/></td>
        <td><Judgement item={row.source}/></td><td><span className="lib-tags"><RuleTagSummary tags={row.ruleTags}/></span></td>
        <td>{row.gaps}</td><td>{row.saved}</td>
      </tr>)}</tbody>
    </table></div> : <div className="lib-cards">{rows.map(row => <article className="sg-panel lib-card lib-case-card" key={row.id}>
      <h2><Link className="lib-row-link" to={`/library/${row.id}`}>{row.title}</Link></h2>
      <p>{row.symbol}</p><Tags tags={row.tags}/>
      <dl><dt>周期（UTC）</dt><dd>{row.window} · {row.duration}</dd><dt>底→顶</dt><dd>{row.rise}</dd>
        <dt>顶→底</dt><dd>{row.fall}</dd><dt>AI 判断</dt><dd><Judgement item={row.source}/></dd>
        <dt>规则标签</dt><dd className="lib-tags"><RuleTagSummary tags={row.ruleTags}/></dd>
        <dt>数据缺口</dt><dd>{row.gaps}</dd>
        <dt>保存时间（UTC）</dt><dd>{row.saved}</dd></dl>
    </article>)}</div>}
  </div>;
}

function Judgement({ item }: { item: LibraryCase }) {
  const text = judgementText(item);
  if (item.analysis_status === 'completed' && text !== '—') return <RuleChip warn>{text}</RuleChip>;
  return text;
}

function Tags({ tags }: { tags: string[] }) {
  return <div className="lib-tags">{tags.map((tag, index) => <span className="sg-tag" key={index}>{tag}</span>)}</div>;
}

export function LibraryList() {
  const query = useQuery({ queryKey: ['library', 'cases'], queryFn: ({ signal }) => libraryGet<LibraryCase[]>('/cases', signal), refetchInterval: false });
  const cases = query.data ?? noCases;
  return <div className="sg lib-page">
    {cases.length > 0 && <div className="lib-actions"><Link className="sg-button lib-primary" to="/library/new">新建案例</Link></div>}
    {query.isPending ? <p role="status">读取案例…</p> : query.isError
      ? <p role="alert">{errorMessage(query.error)}</p> : <CaseList cases={cases}/>}
  </div>;
}

function DateField({ label, value, change }: { label: string; value: string; change: (value: string) => void }) {
  return <label>{label}<input type="datetime-local" step={60} value={value} onChange={event => change(event.target.value)}/></label>;
}

function MetadataFields({ fields, change }: { fields: CaseFields; change: (fields: CaseFields) => void }) {
  const [tag, setTag] = useState('');
  const addTag = () => {
    const value = tag.trim();
    if (!value || fields.tags.length >= 10 || [...value].length > 20) return;
    if (!fields.tags.includes(value)) change({ ...fields, tags: [...fields.tags, value] });
    setTag('');
  };
  return <>
    <label>标题<input value={fields.title} maxLength={80} onChange={event => change({ ...fields, title: event.target.value })}/></label>
    <label>标签<input placeholder="按 Enter 添加" value={tag} maxLength={20} disabled={fields.tags.length >= 10}
      onChange={event => setTag(event.target.value)}
      onKeyDown={event => {
        if (event.key !== 'Enter' || event.nativeEvent.isComposing) return;
        event.preventDefault();
        addTag();
      }}/></label>
    <div className="lib-tags">{fields.tags.map((value, index) => <button className="sg-tag" type="button" key={index}
      aria-label={`移除标签 ${value}`} onClick={() => change({ ...fields, tags: fields.tags.filter((_, i) => i !== index) })}>{value} ×</button>)}</div>
    <label>备注<textarea rows={4} maxLength={2000} value={fields.notes ?? ''} onChange={event => change({ ...fields, notes: event.target.value || null })}/></label>
  </>;
}

export function MarkerEditor({ points, change, series, symbol, preview, relative }: {
  points: Points; change: (points: Points) => void; series: Series; symbol: string; preview?: Preview; relative?: boolean;
}) {
  const [armed, setArmed] = useState<Marker | null>(null);
  const [clickError, setClickError] = useState('');
  const closes = series[symbol];
  const available = useMemo(() => new Set(closes.filter(row => row.close !== null).map(row => Date.parse(row.time))), [closes]);
  const summary = phaseSummary(points, closes);
  function setPoint(key: Marker, time: string | null) {
    setClickError('');
    setArmed(null);
    change({ ...points, [key]: time });
  }
  return <>
    <LibraryChart series={series} symbol={symbol} points={points} relative={relative} onMinute={time => {
      if (!armed) return;
      if (available.has(Date.parse(time))) setPoint(armed, time);
      else setClickError('请选择有真实收盘价的分钟。');
    }}/>
    <div className="lib-markers">{markers.map(key => <div key={key}>
      <button type="button" className="sg-button" aria-pressed={armed === key} onClick={() => {
        setClickError('');
        setArmed(armed === key ? null : key);
      }}>标记{markerNames[key]}</button>
      <DateField label={`${markerNames[key]}（UTC）`} value={utcField(points[key])} change={value => setPoint(key, utcValue(value) || null)}/>
    </div>)}</div>
    {armed && <p role="status">请在图上点击{markerNames[armed]}的分钟。</p>}
    {clickError && <p role="alert">{clickError}</p>}
    {preview && <div className="lib-actions">
      <button className="sg-button" type="button" onClick={() => {
        setArmed(null);
        setClickError('');
        change(suggestedPoints(preview));
      }}>使用建议点</button>
      {!!preview.missing_markers.length && <span className="lib-muted">缺少建议点 · {preview.missing_markers.map(key => markerNames[key]).join('、')}</span>}
    </div>}
    <p className="sg-number">{summary ?? '请设置三个标记以计算涨跌幅及用时。'}</p>
  </>;
}

function PreviewEditor({ preview, symbol, start, end, fields, create }: {
  preview: Preview; symbol: string; start: string; end: string; fields: CaseFields;
  create: (points: Points) => void;
}) {
  const [points, setPoints] = useState(() => suggestedPoints(preview));
  const series = useMemo(() => ({ [symbol]: preview.series }), [symbol, preview.series]);
  const invalid = formError(fields, points, preview.series, start, end);
  return <>
    <MarkerEditor points={points} change={setPoints} series={series} symbol={symbol} preview={preview}/>
    <p className="lib-muted">{qualityText(preview)} · {preview.minutes_present} / {preview.minutes_expected} 分钟</p>
    {invalid && <p className="lib-muted">{invalid}</p>}
    <button type="button" className="sg-button lib-primary" disabled={!!invalid || preview.non_final > 0} onClick={() => create(points)}>保存到特征库</button>
  </>;
}

export function LibraryNew() {
  const [params] = useSearchParams();
  const navigate = useNavigate();
  const client = useQueryClient();
  const [draftSymbol, setSymbol] = useState(params.get('symbol') ?? '');
  const [endInput, setEnd] = useState<string | null>(() => params.has('end') ? utcField(params.get('end')) : null);
  const [startInput, setStart] = useState<string | null>(() => params.has('start') ? utcField(params.get('start')) : null);
  const mover = params.get('mover');
  const moverEventId = mover && /^\d+$/.test(mover) ? Number(mover) : null;
  const [days, setDays] = useState(3);
  const [metadata, setMetadata] = useState<Omit<CaseFields, 'title'> & { title: string | null }>({ ...initialFields, title: null });
  const symbol = resolveMarket(draftSymbol);
  const bounds = useQuery({
    queryKey: ['library', 'bounds', symbol], enabled: !!symbol && endInput === null,
    queryFn: ({ signal }) => libraryGet<Bounds>('/bounds', signal, { symbol }), refetchInterval: false, refetchOnWindowFocus: false,
  });
  const end = utcValue(endInput ?? utcField(bounds.data?.latest_final));
  const start = utcValue(startInput ?? utcField(end ? new Date(Date.parse(end) - days * 1440 * minute).toISOString() : ''));
  const fields = { ...metadata, title: metadata.title ?? (symbol && start ? `${symbol} ${start.slice(5, 10)} 周期` : '') };
  const invalid = windowError(start, end);
  const preview = useQuery({
    queryKey: ['library', 'preview', symbol, start, end], enabled: !!symbol && !invalid,
    queryFn: ({ signal }) => libraryGet<Preview>('/preview', signal, { symbol, start, end }),
    refetchInterval: false, refetchOnWindowFocus: false,
  });
  const save = useMutation({
    mutationFn: async (points: Points) => (await m2Http.post<LibraryCase>('/library/cases', {
      symbol, window_start: start, window_end: end, ...fields, ...points,
      ...(moverEventId === null ? {} : { mover_event_id: moverEventId }),
    })).data,
    onSuccess: item => {
      void client.invalidateQueries({ queryKey: ['library', 'cases'] });
      navigate(`/library/${item.id}`);
    },
  });
  return <div className="sg lib-page">
    <div className="lib-actions"><Link to="/library">返回特征库</Link><h2>新建案例</h2></div>
    <fieldset className="lib-grid" disabled={save.isPending}>
      <section className="sg-panel lib-fields" aria-label="案例设置">
        <label>合约<input placeholder="如 BLUR 或 BLUR-USDT-SWAP" value={draftSymbol} onChange={event => setSymbol(event.target.value.toUpperCase())}/></label>
        {draftSymbol && !symbol && <p role="alert">请输入有效合约代码，例如 BLUR-USDT-SWAP。</p>}
        <DateField label="开始（UTC）" value={utcField(start)} change={setStart}/>
        <DateField label="结束（UTC，不含）" value={utcField(end)} change={setEnd}/>
        <div className="lib-actions">{[3, 7].map(value => <button type="button" className="sg-button" key={value}
          aria-pressed={startInput === null && days === value} onClick={() => { setDays(value); setStart(null); }}>{value} 天</button>)}</div>
        <MetadataFields fields={fields} change={next => setMetadata({ ...next, title: next.title === fields.title ? metadata.title : next.title })}/>
      </section>
      <section className="sg-panel lib-fields" aria-label="窗口预览">
        {bounds.isError && <p role="alert">{errorMessage(bounds.error)}</p>}
        {symbol && bounds.isFetching && <p role="status">读取最终分钟…</p>}
        {preview.isFetching && <p role="status">读取窗口预览…</p>}
        {symbol && !bounds.isFetching && !bounds.isError && invalid && <p role="alert">{invalid}</p>}
        {preview.isError && <p role="alert">{errorMessage(preview.error)}</p>}
        {preview.data && !preview.isError
          ? <PreviewEditor key={`${symbol}:${start}:${end}`} preview={preview.data} symbol={symbol!} start={start} end={end} fields={fields} create={points => save.mutate(points)}/>
          : <button type="button" className="sg-button lib-primary" disabled>保存到特征库</button>}
        {save.isError && <p role="alert">{errorMessage(save.error)}</p>}
      </section>
    </fieldset>
  </div>;
}

export function DeleteCase({ title, remove, busy, error }: { title: string; remove: () => void; busy: boolean; error?: string }) {
  return <Dialog.Root>
    <Dialog.Trigger asChild><button className="sg-button lib-delete-trigger" type="button">删除</button></Dialog.Trigger>
    <Dialog.Portal><Dialog.Overlay className="sg sg-sheet-overlay"/><Dialog.Content className="sg sg-panel lib-dialog">
      <Dialog.Title>删除案例</Dialog.Title>
      <Dialog.Description>确定删除「{title}」及保存的分钟数据？</Dialog.Description>
      {error && <p role="alert">{error}</p>}
      <div className="lib-actions">
        <Dialog.Close asChild><button className="sg-button" disabled={busy} type="button">取消</button></Dialog.Close>
        <button className="sg-button lib-danger" disabled={busy} type="button" onClick={remove}>确认删除</button>
      </div>
    </Dialog.Content></Dialog.Portal>
  </Dialog.Root>;
}

function Detail({ item, series, phone }: { item: LibraryCase; series: Series; phone: boolean }) {
  const navigate = useNavigate();
  const client = useQueryClient();
  const path = `/cases/${item.id}`;
  const [fields, setFields] = useState<CaseFields | null>(null);
  const [points, setPoints] = useState<Points>(item);
  const digestQuery = useQuery({
    queryKey: ['library', 'digest', item.id],
    queryFn: ({ signal }) => libraryGet<CaseDigest>(`${path}/digest`, signal),
    refetchInterval: false, refetchOnWindowFocus: false,
  });
  const analysisQuery = useQuery({
    queryKey: ['library', 'analysis', item.id],
    queryFn: ({ signal }) => libraryGet<CaseAnalysisView>(`${path}/analysis`, signal),
    refetchInterval: query => {
      const status = query.state.data?.analysis?.status;
      return status === 'pending' || status === 'running' ? 3000 : false;
    },
    refetchOnWindowFocus: false,
  });
  const generate = useMutation({
    mutationFn: (force: boolean) => m2Http.post('/library' + path + '/analysis', null, force ? { params: { force: true } } : undefined),
    onSuccess: () => {
      void client.invalidateQueries({ queryKey: ['library', 'analysis', item.id] });
      void client.invalidateQueries({ queryKey: ['library', 'cases'] });
    },
  });
  const phases = useMemo(() => digestQuery.data ? phaseWindow(digestQuery.data) : undefined, [digestQuery.data]);
  const patch = useMutation({
    mutationFn: async (body: CaseFields & Points) => (await m2Http.patch<LibraryCase>('/library' + path, body)).data,
    onSuccess: next => {
      client.setQueryData(['library', 'case', item.id], next);
      void client.invalidateQueries({ queryKey: ['library', 'cases'] });
      void client.invalidateQueries({ queryKey: ['library', 'digest', item.id] });
      void client.invalidateQueries({ queryKey: ['library', 'analysis', item.id] });
      setFields(null);
    },
  });
  const remove = useMutation({
    mutationFn: () => m2Http.delete('/library' + path),
    onSuccess: () => {
      void client.invalidateQueries({ queryKey: ['library', 'cases'] });
      navigate('/library');
    },
  });
  const invalid = fields ? formError(fields, points, series[item.symbol] ?? [], item.window_start, item.window_end) : '';
  function save(event: FormEvent) {
    event.preventDefault();
    if (fields && !invalid && !patch.isPending) patch.mutate({ ...fields, ...points });
  }
  const summary = item.summary;
  return <>
    <header className="sg-panel lib-card">
      <Link className="lib-back" to="/library">返回特征库</Link>
      <div className="lib-detail-title">
        <h2>{item.title}</h2>
        <div className="lib-actions lib-detail-actions">
          <button className="sg-button" type="button" disabled={!!fields} onClick={() => {
            patch.reset();
            setFields({ title: item.title, tags: item.tags, notes: item.notes });
            setPoints({ bottom_at: item.bottom_at, top_at: item.top_at, end_bottom_at: item.end_bottom_at });
          }}>编辑</button>
          <DeleteCase title={item.title} busy={remove.isPending} error={remove.isError ? errorMessage(remove.error) : undefined} remove={() => remove.mutate()}/>
        </div>
      </div>
      <p>{item.symbol} · {utcText(item.window_start)} → {utcText(item.window_end)} UTC · {periodDuration(summary.minutes_expected)}</p>
      <Tags tags={item.tags}/>
    </header>
    {fields ? <form onSubmit={save}><fieldset className="lib-grid" disabled={patch.isPending}>
      <section className="sg-panel lib-fields" aria-label="编辑案例">
        <MetadataFields fields={fields} change={setFields}/>
        <div className="lib-actions"><button className="sg-button lib-primary" disabled={!!invalid}>保存修改</button>
          <button className="sg-button" type="button" onClick={() => setFields(null)}>取消编辑</button></div>
        {invalid && <p className="lib-muted">{invalid}</p>}
        {patch.isError && <p role="alert">{errorMessage(patch.error)}</p>}
      </section>
      <section className="sg-panel lib-fields"><MarkerEditor points={points} change={setPoints} series={series} symbol={item.symbol} relative/></section>
    </fieldset></form> : <section className="sg-panel lib-card">
      <h3>走势与关键指标</h3>
      <p className="lib-muted">逐小时 · UTC · 阶段由三个标记划分</p>
      <LibraryChart series={series} symbol={item.symbol} points={item} relative hourly={digestQuery.data?.hourly} phases={phases}/>
    </section>}
    <section className="sg-panel lib-card">
      <h3>阶段对比</h3>
      <p className="lib-muted">程序计算 · 来自案例保存的分钟快照 · 不经过 AI</p>
      {digestQuery.isPending ? <p role="status">读取阶段对比…</p>
        : digestQuery.isError ? <p role="alert">{errorMessage(digestQuery.error)}</p>
        : digestQuery.data && <PhaseCompare digest={digestQuery.data} phone={phone}/>}
    </section>
    <section className="sg-panel lib-card">
      {analysisQuery.isPending ? <><h3>AI 周期解读</h3><p role="status">读取解读…</p></>
        : analysisQuery.isError ? <><h3>AI 周期解读</h3><p role="alert">{errorMessage(analysisQuery.error)}</p></>
        : analysisQuery.data && <NarrativeCard
          view={analysisQuery.data} digest={digestQuery.data} phone={phone} busy={generate.isPending}
          fault={generate.isError ? errorMessage(generate.error) : undefined}
          regenerate={() => generate.mutate(true)} retry={() => generate.mutate(false)}/>}
    </section>
    <section className="sg-panel lib-card">
      <h3>周期摘要</h3>
      <dl><dt>底→顶</dt><dd>{percent(summary.rise_pct)} · {hours(summary.rise_minutes)}</dd>
        <dt>顶→底</dt><dd>{percent(summary.fall_pct)} · {hours(summary.fall_minutes)}</dd>
        <dt>分钟记录</dt><dd>{summary.minutes_present} / {summary.minutes_expected}</dd>
        <dt>数据缺口</dt><dd>{qualityText(summary)}</dd></dl>
      {item.notes && <><h3>备注</h3><p className="lib-notes">{item.notes}</p></>}
    </section>
  </>;
}

export function LibraryDetail() {
  const { id } = useParams();
  const { containerRef, width } = useContainerWidth();
  const phone = width !== null && width < 700;
  const path = `/cases/${id}`;
  const item = useQuery({ queryKey: ['library', 'case', id], queryFn: ({ signal }) => libraryGet<LibraryCase>(path, signal), refetchInterval: false });
  const series = useQuery({ queryKey: ['library', 'series', id], queryFn: ({ signal }) => libraryGet<Series>(path + '/series', signal), refetchInterval: false });
  return <div className="sg lib-page" ref={containerRef}>
    {item.isError || series.isError ? <p role="alert">{errorMessage(item.error ?? series.error)}</p>
      : item.data && series.data ? <Detail key={id} item={item.data} series={series.data} phone={phone}/>
        : <p role="status">读取案例…</p>}
  </div>;
}
