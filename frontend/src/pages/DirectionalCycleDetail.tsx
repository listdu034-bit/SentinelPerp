import { useState } from 'react';
import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query';
import { Link, useParams } from 'react-router-dom';
import { m2Http } from '../m2';
import CycleChart from '../signal/CycleChart';
import { CycleTypeTag, FallTypeTag } from './DirectionalCycles';
import {
  PRE_LIVE_DATA_NOTE,
  coin,
  duration,
  formatRiseTypeLabel,
  formatTopTypeLabel,
  number,
  percent,
  phases,
  signedPercent,
  type CycleDetail,
  type Phase,
} from '../signal/directionalCycles';
import { libraryGet } from '../signal/library';
import { localMinute } from '../signal/data';
import '../signal/tokens.css';
import '../signal/signal.css';
import '../signal/library.css';
import '../signal/directionalCycles.css';

const phaseNames = Object.keys(phases) as Phase[];
const columns = [
  '阶段', '用时 (h)', '价格变化', '成交额 (USD/h)', '成交额 / 蓄势', 'OI 变化',
  '资金费 (bps)', '基差 (bps)', '散户多空比', '大户持仓比', '多头强平 (USD)', '空头强平 (USD)', '买卖比', 'OBI',
];

export function CycleProfile({ cycle }: { cycle: CycleDetail }) {
  return <section className="sg-panel cycle-panel">
    <h2>阶段数据</h2>
    <div className="lib-table cycle-matrix" tabIndex={0}>
      <table aria-label="阶段数据">
        <thead><tr>{columns.map(label => <th key={label}>{label}</th>)}</tr></thead>
        <tbody>{phaseNames.map(phase => {
          const row = cycle.profile?.[phase];
          const values = [
            number(row?.hours), percent(row?.price_change_pct), number(row?.volume_per_hour, 0),
            number(row?.volume_x_pre), percent(row?.oi_change_pct), number(row?.funding_bps),
            number(row?.basis_bps), `${number(row?.retail_start)} → ${number(row?.retail_end)}`,
            `${number(row?.top_ls_start)} → ${number(row?.top_ls_end)}`,
            number(row?.long_liq_usd, 0), number(row?.short_liq_usd, 0),
            number(row?.buy_sell_ratio), number(row?.obi),
          ];
          return <tr key={phase}><th scope="row">{phases[phase]}</th>
            {values.map((value, index) => <td key={columns[index + 1]}>{value}</td>)}
          </tr>;
        })}</tbody>
      </table>
    </div>
  </section>;
}

function StoryParagraphs({ story }: { story: string }) {
  return story.trim().split(/\r?\n[ \t]*\r?\n\s*/).map((paragraph, index) => {
    const label = phaseNames.map(phase => `${phases[phase]}：`)
      .find(prefix => index > 0 && paragraph.startsWith(prefix));
    return <p key={index}>{label ? <><strong>{label}</strong>{paragraph.slice(label.length)}</> : paragraph}</p>;
  });
}

export default function DirectionalCycleDetail() {
  const { id } = useParams();
  const path = `/cycles/${encodeURIComponent(id ?? '')}`;
  const key = ['library', 'cycle-document', 'v2', id];
  const client = useQueryClient();
  const query = useQuery({
    queryKey: key,
    queryFn: ({ signal }) => libraryGet<CycleDetail>(path, signal),
    refetchInterval: state => ['pending', 'running'].includes(state.state.data?.analysis_status ?? '') ? 5000 : false,
  });
  const regenerate = useMutation({
    mutationFn: () => m2Http.post(`/library${path}/analysis`),
    onSuccess: () => client.invalidateQueries({ queryKey: key }),
  });
  const [feedbackOpen, setFeedbackOpen] = useState(false);
  const [feedbackNote, setFeedbackNote] = useState('');
  const [toastId, setToastId] = useState<string | null>(null);
  const [flaggedId, setFlaggedId] = useState<string | null>(null);
  const submitFeedback = useMutation({
    mutationFn: (note: string) =>
      m2Http.post(`/library${path}/feedback`, note.trim() ? { note: note.trim() } : {}),
    onSuccess: () => {
      setFlaggedId(id ?? '');
      setFeedbackOpen(false);
      setFeedbackNote('');
      setToastId(id ?? '');
      client.invalidateQueries({ queryKey: key });
    },
  });
  const cycle = query.data;
  const busy = cycle?.analysis_status === 'pending' || cycle?.analysis_status === 'running';
  const canFlag = cycle?.venue === 'binance' && cycle?.status === 'complete';
  const userFlagged = Boolean(cycle?.user_flagged || (id != null && flaggedId === id));
  const feedbackToast = id != null && toastId === id;
  const riseLabel = formatRiseTypeLabel(cycle?.rise_type);
  const topLabel = formatTopTypeLabel(cycle?.top_type, cycle?.top_clear_reason);
  const emptyTypeText = '—';
  const fallMetrics = cycle?.fall_metrics ?? null;
  return <div className="sg lib-page directional-cycles">
    <Link className="cycle-back" to="/library">← 特征库</Link>
    {query.isPending ? <p role="status">读取周期…</p> : query.isError || !cycle ?
      <p role="alert">周期详情暂时无法读取。</p> : <>
        <header className="cycle-document-heading">
          <div className="cycle-document-title"><h1>{coin(cycle.symbol)}：涨 {percent(cycle.rise_pct, 0)} → 跌 {percent(cycle.fall_pct, 0)}，{duration(cycle.hours_up + cycle.hours_down)}</h1>
            <CycleTypeTag type={cycle.type} insufficient={cycle.type_insufficient} />
            {canFlag && (
              userFlagged ? (
                <span className="cycle-flagged-badge">已标记，等待重新判断</span>
              ) : (
                <button
                  className="sg-button cycle-flag-btn"
                  type="button"
                  onClick={() => {
                    setFeedbackOpen(open => !open);
                    setToastId(null);
                  }}
                >
                  判错了
                </button>
              )
            )}
          </div>
          {feedbackToast && (
            <p className="cycle-feedback-toast" role="status">已记下，会重新判断</p>
          )}
          {canFlag && !userFlagged && feedbackOpen && (
            <form
              className="sg-panel cycle-feedback-box"
              onSubmit={event => {
                event.preventDefault();
                submitFeedback.mutate(feedbackNote);
              }}
            >
              <label htmlFor="cycle-feedback-note">补充说明（可选，最多 300 字）</label>
              <textarea
                id="cycle-feedback-note"
                rows={2}
                maxLength={300}
                value={feedbackNote}
                placeholder="例如：只是暴跌后的反弹，或起涨点划晚了"
                onChange={event => setFeedbackNote(event.target.value.slice(0, 300))}
              />
              <div className="cycle-feedback-actions">
                <span className="cycle-feedback-count">{feedbackNote.length}/300</span>
                <button
                  className="sg-button"
                  type="button"
                  disabled={submitFeedback.isPending}
                  onClick={() => setFeedbackOpen(false)}
                >
                  取消
                </button>
                <button
                  className="sg-button cycle-flag-btn"
                  type="submit"
                  disabled={submitFeedback.isPending}
                >
                  {submitFeedback.isPending ? '提交中…' : '确认提交'}
                </button>
              </div>
              {submitFeedback.isError && <p role="alert">提交失败，请重试。</p>}
            </form>
          )}
          <section className="sg-panel cycle-stf-strip" aria-label="周期链路">
            <div className="cycle-stf-chain">
              <span className="cycle-stf-node">
                <span className="cycle-stf-label">涨法</span>
                <strong className={riseLabel ? 'cycle-stf-value' : 'cycle-stf-value is-empty'}>{riseLabel ?? emptyTypeText}</strong>
                {riseLabel && cycle.rise_type_source && (
                  <span
                    className={`cycle-st-source is-${cycle.rise_type_source}`}
                    title={
                      cycle.rise_type_source === 'live'
                        ? '来自上线后实时周期事件 (cycle_type_events)'
                        : '来自已完成周期的事后特征归类 (library_cycles)'
                    }
                  >
                    {cycle.rise_type_source === 'live' ? '实时' : '事后'}
                  </span>
                )}
              </span>
              <span className="cycle-stf-arrow" aria-hidden="true">→</span>
              <span className="cycle-stf-node">
                <span className="cycle-stf-label">见顶</span>
                <strong className={topLabel ? 'cycle-stf-value' : 'cycle-stf-value is-empty'}>{topLabel ?? emptyTypeText}</strong>
                {topLabel && cycle.top_type_source && (
                  <span
                    className={`cycle-st-source is-${cycle.top_type_source}`}
                    title={
                      cycle.top_type_source === 'live'
                        ? '来自上线后实时见顶事件 (cycle_type_events)'
                        : '来自已完成周期的事后特征归类 (library_cycles)'
                    }
                  >
                    {cycle.top_type_source === 'live' ? '实时' : '事后'}
                  </span>
                )}
              </span>
              <span className="cycle-stf-arrow" aria-hidden="true">→</span>
              <span className="cycle-stf-node">
                <span className="cycle-stf-label">下跌</span>
                {cycle.fall_type ? (
                  <FallTypeTag fallType={cycle.fall_type} basis={cycle.fall_type_basis} />
                ) : (
                  <strong className="cycle-stf-value is-empty">{emptyTypeText}</strong>
                )}
              </span>
            </div>
            {cycle.type_insufficient && (
              <p className="cycle-tracking" role="note">{PRE_LIVE_DATA_NOTE}</p>
            )}
            {fallMetrics && (
              <dl className="cycle-fall-metrics" aria-label="下跌指标">
                <div>
                  <dt>反抽 ≥8%</dt>
                  <dd>
                    {fallMetrics.bounces_ge8} 次
                    {fallMetrics.squeeze_bounces != null && fallMetrics.squeeze_bounces > 0
                      ? `（逼空 ${fallMetrics.squeeze_bounces}）`
                      : ''}
                  </dd>
                </div>
                <div>
                  <dt>最大反抽</dt>
                  <dd>{percent(fallMetrics.max_bounce_pct)}</dd>
                </div>
                <div>
                  <dt>首段</dt>
                  <dd>{percent(fallMetrics.leg1_depth_pct)} / {duration(fallMetrics.leg1_hours)}</dd>
                </div>
                <div>
                  <dt>下跌费率</dt>
                  <dd>{fallMetrics.fall_funding_bps == null ? '—' : `${number(fallMetrics.fall_funding_bps, 1)} bps`}</dd>
                </div>
                <div>
                  <dt>币本位 OI</dt>
                  <dd>{signedPercent(fallMetrics.oi_chg_pct)}</dd>
                </div>
                <div>
                  <dt>做空 Carry</dt>
                  <dd>{signedPercent(fallMetrics.short_carry_pct, 2)}</dd>
                </div>
              </dl>
            )}
          </section>
          <dl>{[['起涨', cycle.start_at], ['见顶', cycle.top_at], ['跌完', cycle.low_at]].map(([label, time]) =>
            <div key={label}><dt>{label}</dt><dd><time dateTime={time}>{localMinute(time)}</time></dd></div>
          )}</dl>
        </header>
        <CycleChart cycle={cycle} windowStart={cycle.window_start} windowEnd={cycle.window_end} />
        <CycleProfile cycle={cycle} />
        <section className="sg-panel cycle-panel cycle-story">
          <header><h2>AI 分析</h2><button className="sg-button" type="button" disabled={busy || regenerate.isPending}
            onClick={() => regenerate.mutate()}>{cycle.analysis_status === 'failed' ? '重试' : '重新生成'}</button></header>
          {regenerate.isError && <p role="alert">暂时无法提交，请重试。</p>}
          {busy && <p role="status">生成中</p>}
          {cycle.analysis_status === 'failed' && <p role="alert">{cycle.analysis_error || '生成失败，请重试。'}</p>}
          {cycle.analysis_text ? <StoryParagraphs story={cycle.analysis_text} /> : cycle.legacy_analysis ?
            <><h3>旧版分析</h3><p>{cycle.legacy_analysis.summary}</p>
              {Object.entries(cycle.legacy_analysis.phases ?? {}).map(([phase, story]) => <p key={phase}>{story}</p>)}</>
            : !busy && cycle.analysis_status !== 'failed' && <p>生成中</p>}
        </section>
      </>}
  </div>;
}
