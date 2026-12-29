import { useState } from 'react';
import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query';
import { Link, useParams } from 'react-router-dom';
import { m2Http } from '../m2';
import CycleBarsChart from '../signal/CycleBarsChart';
import ProgramReportMarkdown from '../signal/ProgramReportMarkdown';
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
  type DeepReport,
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

const DEFAULT_TAG_LABELS: Record<string, string> = {
  leveraged_long_build: '杠杆新仓推升',
  active_chase_buy: '主动追买',
  short_squeeze: '空头回补逼空',
  hybrid_buy_squeeze: '追买 + 逼空混合',
  spot_or_external_led: '现货/外部主导',
  thin_book_spike: '薄盘口冲高',
  long_profit_take: '多头止盈退场',
  distribution_absorption: '挂单吸收派发',
  short_capitulation: '空头投降爆仓顶',
  long_crowding_exhaustion: '多头拥挤衰竭',
  abrupt_dump: '急跌砸盘见顶',
  voluntary_unwind: '主动减仓回落',
  long_liq_cascade: '多头强平冲击',
  short_attack: '新空单砸盘',
  squeeze_bounce_bleed: '逼空反抽后阴跌',
  retail_contrarian: '账户多数逆势',
  retail_fomo_chase: '散户追涨接盘',
  whale_retail_diverge: '大户与账户分化',
  broad_consensus_long: '全市场一致偏多',
  data_insufficient: '数据不足',
};

function tagText(tag: string, labels?: Record<string, string>): string {
  return labels?.[tag] ?? DEFAULT_TAG_LABELS[tag] ?? tag;
}

export function DeepReportView({
  report,
  cycleId,
  onFeedbackSuccess,
  readOnly = false,
}: {
  report: DeepReport;
  cycleId: string;
  onFeedbackSuccess: () => void;
  readOnly?: boolean;
}) {
  const [fbOpen, setFbOpen] = useState(false);
  const [fbNote, setFbNote] = useState('');
  const [fbSentId, setFbSentId] = useState<string | null>(null);
  const submitReportFeedback = useMutation({
    mutationFn: (note: string) =>
      m2Http.post(
        `/library/cycles/${encodeURIComponent(cycleId)}/report-feedback`,
        note.trim() ? { note: note.trim() } : {},
      ),
    onSuccess: () => {
      setFbOpen(false);
      setFbNote('');
      setFbSentId(cycleId);
      onFeedbackSuccess();
    },
  });
  const feedbackPending = Boolean(
    report.feedback_pending ||
      (report.user_feedback && !report.user_feedback.resolved_at) ||
      fbSentId === cycleId,
  );
  const labels = report.tag_labels;

  return (
    <div className="cycle-deep-report">
      <div className="cycle-deep-report-meta">
        <span>时间均为北京时间 · 持仓按币数（oi_coin）计</span>
        {report.mode === 'light' && (
          <span className="cycle-type-tag">轻量模式（无爆仓/盘口）</span>
        )}
        {!readOnly && (
          feedbackPending ? (
            <span className="cycle-flagged-badge">已反馈，等待重写</span>
          ) : (
            <button
              className="sg-button cycle-flag-btn"
              type="button"
              onClick={() => setFbOpen(open => !open)}
            >
              报告有问题
            </button>
          )
        )}
      </div>

      {!readOnly && fbSentId === cycleId && (
        <p className="cycle-feedback-toast" role="status">已记下，会按你的说明重写报告</p>
      )}

      {!readOnly && fbOpen && !feedbackPending && (
        <form
          className="sg-panel cycle-feedback-box"
          onSubmit={event => {
            event.preventDefault();
            submitReportFeedback.mutate(fbNote);
          }}
        >
          <label htmlFor="report-feedback-note">报告哪里写错了（可选，最多 300 字）</label>
          <textarea
            id="report-feedback-note"
            rows={2}
            maxLength={300}
            value={fbNote}
            placeholder="例如：第 4 段忽略了大户转空，或把 0.005% 费率说成了最低档"
            onChange={event => setFbNote(event.target.value.slice(0, 300))}
          />
          <div className="cycle-feedback-actions">
            <span className="cycle-feedback-count">{fbNote.length}/300</span>
            <button
              className="sg-button"
              type="button"
              disabled={submitReportFeedback.isPending}
              onClick={() => setFbOpen(false)}
            >
              取消
            </button>
            <button
              className="sg-button cycle-flag-btn"
              type="submit"
              disabled={submitReportFeedback.isPending}
            >
              {submitReportFeedback.isPending ? '提交中…' : '确认提交'}
            </button>
          </div>
          {submitReportFeedback.isError && <p role="alert">提交失败，请重试。</p>}
        </form>
      )}

      {report.status === 'flagged' && (
        <div className="cycle-report-warning" role="alert">
          <strong>自动复核告警：</strong>
          <span>该报告未通过自动复核，部分解读可能与数据包存在偏差，请结合原始数据核对。</span>
          {report.audit_faults.length > 0 && (
            <ul>
              {report.audit_faults.slice(0, 5).map((flt, idx) => (
                <li key={`${flt.category}-${idx}`}>
                  {flt.location ? `${flt.location}：` : ''}
                  {flt.detail}
                </li>
              ))}
            </ul>
          )}
        </div>
      )}

      {report.data_gaps_note && (
        <p className="cycle-tracking" role="note">数据缺口：{report.data_gaps_note}</p>
      )}

      <div className="cycle-report-block">
        <h3>一句话</h3>
        <p className="cycle-report-oneliner">{report.one_liner}</p>
      </div>

      {report.volume && (
        <div className="cycle-report-block">
          <h3>成交额</h3>
          <p className="cycle-report-oneliner">{report.volume}</p>
        </div>
      )}

      <div className="cycle-report-block">
        <h3>逐段走势（时间连续，不跳段）</h3>
        <div className="lib-table cycle-report-table" tabIndex={0}>
          <table aria-label="逐段走势">
            <thead>
              <tr>
                <th>阶段</th>
                <th>时间</th>
                <th>价格</th>
                <th>持仓（币）</th>
                <th>谁在买、谁在卖</th>
              </tr>
            </thead>
            <tbody>
              {report.phases.map(ph => (
                <tr key={ph.id}>
                  <th scope="row">{ph.id} {ph.title}</th>
                  <td className="is-nowrap">{ph.start_bj}–{ph.end_bj}</td>
                  <td className="is-nowrap">{ph.price_summary ?? '—'}</td>
                  <td className="is-nowrap">{ph.oi_coin_summary ?? '—'}</td>
                  <td className="cycle-report-narrative">
                    <div>{ph.narrative}</div>
                    {(ph.who_buys || ph.who_sells) && (
                      <div className="cycle-report-who">
                        {ph.who_buys && <span>买方：{ph.who_buys}</span>}
                        {ph.who_sells && <span>卖方：{ph.who_sells}</span>}
                      </div>
                    )}
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      </div>

      {report.anomalies.length > 0 && (
        <div className="cycle-report-block">
          <h3>
            特征库反常对比
            {report.reviewed_cohort_count ? `（${report.reviewed_cohort_count} 个已审核周期）` : ''}
          </h3>
          <ul className="cycle-report-list">
            {report.anomalies.map((item, idx) => (
              <li key={`${item.metric}-${idx}`}>
                <strong>{item.metric}：</strong>
                {item.summary}
              </li>
            ))}
          </ul>
        </div>
      )}

      <div className="cycle-report-block">
        <h3>原因标签</h3>
        <dl className="cycle-report-tags">
          <div>
            <dt>上涨</dt>
            <dd>
              {report.tags.rise_driver.length > 0
                ? report.tags.rise_driver.map(t => (
                    <span key={t} className="cycle-type-tag">{tagText(t, labels)}</span>
                  ))
                : '—'}
            </dd>
          </div>
          <div>
            <dt>见顶</dt>
            <dd>
              {report.tags.top_signal.length > 0
                ? report.tags.top_signal.map(t => (
                    <span key={t} className="cycle-type-tag">{tagText(t, labels)}</span>
                  ))
                : '—'}
            </dd>
          </div>
          <div>
            <dt>下跌</dt>
            <dd>
              {report.tags.fall_driver.length > 0
                ? report.tags.fall_driver.map(t => (
                    <span key={t} className="cycle-type-tag">{tagText(t, labels)}</span>
                  ))
                : '—'}
            </dd>
          </div>
          <div>
            <dt>人群</dt>
            <dd>
              {report.tags.crowd_pattern ? (
                <span className="cycle-type-tag">
                  {tagText(report.tags.crowd_pattern, labels)}
                </span>
              ) : '—'}
            </dd>
          </div>
        </dl>
      </div>

      {report.hypotheses.length > 0 && (
        <div className="cycle-report-block">
          <h3>推测（数据证明不了）</h3>
          <ul className="cycle-report-list">
            {report.hypotheses.map((item, idx) => (
              <li key={idx}>{item}</li>
            ))}
          </ul>
        </div>
      )}

      {report.watch.length > 0 && (
        <div className="cycle-report-block">
          <h3>现在的状态和要盯的</h3>
          <ul className="cycle-report-list">
            {report.watch.map((item, idx) => (
              <li key={idx}>{item}</li>
            ))}
          </ul>
        </div>
      )}

      {report.patch_notes && report.patch_notes.length > 0 && (
        <div className="cycle-report-block">
          <h3>修补记录</h3>
          <ul className="cycle-report-list">
            {report.patch_notes.map((note, idx) => (
              <li key={`${note.location}-${idx}`}>
                <strong>{note.location}：</strong>
                <span>原「{note.old}」→ 现「{note.new}」</span>
                {note.reason && <span>（{note.reason}）</span>}
              </li>
            ))}
          </ul>
        </div>
      )}
    </div>
  );
}

export function ProgramReportView({
  report,
  cycleId,
  onFeedbackSuccess,
}: {
  report: DeepReport;
  cycleId: string;
  onFeedbackSuccess: () => void;
}) {
  const [fbOpen, setFbOpen] = useState(false);
  const [fbNote, setFbNote] = useState('');
  const [fbSentId, setFbSentId] = useState<string | null>(null);
  const [showArchived, setShowArchived] = useState(false);

  const submitReportFeedback = useMutation({
    mutationFn: (note: string) =>
      m2Http.post(
        `/library/cycles/${encodeURIComponent(cycleId)}/report-feedback`,
        note.trim() ? { note: note.trim() } : {},
      ),
    onSuccess: () => {
      setFbOpen(false);
      setFbNote('');
      setFbSentId(cycleId);
      onFeedbackSuccess();
    },
  });

  const archivedQuery = useQuery({
    queryKey: ['library', 'cycle-archived-report', cycleId],
    queryFn: ({ signal }) =>
      libraryGet<DeepReport>(
        `/cycles/${encodeURIComponent(cycleId)}/archived-report`,
        signal,
      ),
    enabled: Boolean(showArchived && report.has_archived_v4),
  });

  const feedbackPending = Boolean(
    report.feedback_pending ||
      (report.user_feedback && !report.user_feedback.resolved_at) ||
      fbSentId === cycleId,
  );
  const labels = report.tag_labels;
  const aiHidden = Boolean(report.status === 'flagged' || report.ai_hidden);
  const markdownBody = report.report_md ?? report.markdown ?? '';

  return (
    <div className="cycle-deep-report cycle-program-report">
      <div className="cycle-deep-report-meta">
        <span>时间均为北京时间 · 持仓按币数（oi_coin）计 · 5 分钟程序报告</span>
        {report.mode === 'light' && (
          <span className="cycle-type-tag">轻量模式（无爆仓/盘口）</span>
        )}
        {feedbackPending ? (
          <span className="cycle-flagged-badge">已反馈，等待重新判断</span>
        ) : (
          <button
            className="sg-button cycle-flag-btn"
            type="button"
            onClick={() => setFbOpen(open => !open)}
          >
            报告有问题
          </button>
        )}
      </div>

      {fbSentId === cycleId && (
        <p className="cycle-feedback-toast" role="status">
          已记下，会按你的说明重新生成综合判断
        </p>
      )}

      {fbOpen && !feedbackPending && (
        <form
          className="sg-panel cycle-feedback-box"
          onSubmit={event => {
            event.preventDefault();
            submitReportFeedback.mutate(fbNote);
          }}
        >
          <label htmlFor="report-feedback-note">
            报告哪里写错了（可选，最多 300 字）
          </label>
          <p className="cycle-tracking">
            提交后会自动重新生成综合判断与标签；程序规则或数据问题会记录供代码修正。
          </p>
          <textarea
            id="report-feedback-note"
            rows={2}
            maxLength={300}
            value={fbNote}
            placeholder="例如：综合判断漏掉了顶前大户转空，或标签未体现逼空"
            onChange={event => setFbNote(event.target.value.slice(0, 300))}
          />
          <div className="cycle-feedback-actions">
            <span className="cycle-feedback-count">{fbNote.length}/300</span>
            <button
              className="sg-button"
              type="button"
              disabled={submitReportFeedback.isPending}
              onClick={() => setFbOpen(false)}
            >
              取消
            </button>
            <button
              className="sg-button cycle-flag-btn"
              type="submit"
              disabled={submitReportFeedback.isPending}
            >
              {submitReportFeedback.isPending ? '提交中…' : '确认提交'}
            </button>
          </div>
          {submitReportFeedback.isError && <p role="alert">提交失败，请重试。</p>}
        </form>
      )}

      {aiHidden ? (
        <div className="cycle-report-warning" role="alert">
          <strong>自动核对提示：</strong>
          <span>{report.ai_hidden_notice || '综合判断未通过自动核对，已隐藏'}</span>
        </div>
      ) : (
        <>
          {report.synthesis && (
            <div className="cycle-report-block">
              <h3>综合判断</h3>
              <p className="cycle-report-oneliner">{report.synthesis}</p>
            </div>
          )}

          {report.hypotheses.length > 0 && (
            <div className="cycle-report-block">
              <h3>推测（数据证明不了）</h3>
              <ul className="cycle-report-list">
                {report.hypotheses.map((item, idx) => (
                  <li key={idx}>{item}</li>
                ))}
              </ul>
            </div>
          )}

          <div className="cycle-report-block">
            <h3>原因标签</h3>
            <dl className="cycle-report-tags">
              <div>
                <dt>上涨</dt>
                <dd>
                  {report.tags.rise_driver.length > 0
                    ? report.tags.rise_driver.map(t => (
                        <span key={t} className="cycle-type-tag">
                          {tagText(t, labels)}
                        </span>
                      ))
                    : '—'}
                </dd>
              </div>
              <div>
                <dt>见顶</dt>
                <dd>
                  {report.tags.top_signal.length > 0
                    ? report.tags.top_signal.map(t => (
                        <span key={t} className="cycle-type-tag">
                          {tagText(t, labels)}
                        </span>
                      ))
                    : '—'}
                </dd>
              </div>
              <div>
                <dt>下跌</dt>
                <dd>
                  {report.tags.fall_driver.length > 0
                    ? report.tags.fall_driver.map(t => (
                        <span key={t} className="cycle-type-tag">
                          {tagText(t, labels)}
                        </span>
                      ))
                    : '—'}
                </dd>
              </div>
              <div>
                <dt>人群</dt>
                <dd>
                  {report.tags.crowd_pattern ? (
                    <span className="cycle-type-tag">
                      {tagText(report.tags.crowd_pattern, labels)}
                    </span>
                  ) : (
                    '—'
                  )}
                </dd>
              </div>
            </dl>
          </div>
        </>
      )}

      {markdownBody && (
        <div className="cycle-program-body">
          <ProgramReportMarkdown markdown={markdownBody} />
        </div>
      )}

      {report.has_archived_v4 && (
        <div className="cycle-archived-section">
          <button
            className="sg-button cycle-archived-toggle"
            type="button"
            aria-expanded={showArchived}
            onClick={() => setShowArchived(open => !open)}
          >
            {showArchived ? '收起旧的 AI 报告' : '查看旧的 AI 报告'}
          </button>
          {showArchived && (
            <div className="sg-panel cycle-archived-v4">
              {archivedQuery.isPending ? (
                <p role="status">读取旧的 AI 报告…</p>
              ) : archivedQuery.isError || !archivedQuery.data ? (
                <p role="alert">旧的 AI 报告暂时无法读取。</p>
              ) : (
                <DeepReportView
                  report={archivedQuery.data}
                  cycleId={cycleId}
                  onFeedbackSuccess={onFeedbackSuccess}
                  readOnly
                />
              )}
            </div>
          )}
        </div>
      )}
    </div>
  );
}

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
        <CycleBarsChart cycle={cycle} />
        <CycleProfile cycle={cycle} />
        {cycle.status === 'complete' && (
          <section className="sg-panel cycle-panel cycle-story">
            <header>
              <h2>AI 分析</h2>
              {!cycle.deep_report && (
                <button className="sg-button" type="button" disabled={busy || regenerate.isPending}
                  onClick={() => regenerate.mutate()}>{cycle.analysis_status === 'failed' ? '重试' : '重新生成'}</button>
              )}
            </header>
            {cycle.deep_report ? (
              cycle.deep_report.format === 'program' ? (
                <ProgramReportView
                  report={cycle.deep_report}
                  cycleId={String(cycle.id)}
                  onFeedbackSuccess={() => client.invalidateQueries({ queryKey: key })}
                />
              ) : (
                <DeepReportView
                  report={cycle.deep_report}
                  cycleId={String(cycle.id)}
                  onFeedbackSuccess={() => client.invalidateQueries({ queryKey: key })}
                />
              )
            ) : (
              <>
                {regenerate.isError && <p role="alert">暂时无法提交，请重试。</p>}
                {busy && <p role="status">生成中</p>}
                {cycle.analysis_status === 'failed' && <p role="alert">{cycle.analysis_error || '生成失败，请重试。'}</p>}
                {cycle.analysis_text ? <StoryParagraphs story={cycle.analysis_text} /> : cycle.legacy_analysis ?
                  <><h3>旧版分析</h3><p>{cycle.legacy_analysis.summary}</p>
                    {Object.entries(cycle.legacy_analysis.phases ?? {}).map(([phase, story]) => <p key={phase}>{story}</p>)}</>
                  : !busy && cycle.analysis_status !== 'failed' && <p>生成中</p>}
              </>
            )}
          </section>
        )}
      </>}
  </div>;
}
