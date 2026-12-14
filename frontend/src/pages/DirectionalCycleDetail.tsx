import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query';
import { Link, useParams } from 'react-router-dom';
import { m2Http } from '../m2';
import CycleChart from '../signal/CycleChart';
import { CycleTypeTag } from './DirectionalCycles';
import { coin, duration, number, percent, phases, type CycleDetail, type Phase } from '../signal/directionalCycles';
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
  const key = ['library', 'cycle-document', id];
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
  const cycle = query.data;
  const busy = cycle?.analysis_status === 'pending' || cycle?.analysis_status === 'running';
  return <div className="sg lib-page directional-cycles">
    <Link className="cycle-back" to="/library">← 特征库</Link>
    {query.isPending ? <p role="status">读取周期…</p> : query.isError || !cycle ?
      <p role="alert">周期详情暂时无法读取。</p> : <>
        <header className="cycle-document-heading">
          <div className="cycle-document-title"><h1>{coin(cycle.symbol)}：涨 {percent(cycle.rise_pct, 0)} → 跌 {percent(cycle.fall_pct, 0)}，{duration(cycle.hours_up + cycle.hours_down)}</h1>
            <CycleTypeTag type={cycle.type} />
          </div>
          <dl>{[['起涨', cycle.start_at], ['见顶', cycle.top_at], ['跌完', cycle.low_at]].map(([label, time]) =>
            <div key={label}><dt>{label}</dt><dd><time dateTime={time}>{localMinute(time)}</time></dd></div>
          )}</dl>
        </header>
        <CycleChart cycle={cycle} />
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
