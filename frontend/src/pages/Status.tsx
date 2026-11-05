import { Empty, Grid, Skeleton, Table } from 'antd';
import {useStatus} from '../api';
import QueryNotice from '../components/QueryNotice';
import {bytes,number,timestamp} from '../format';
import {streamLabel,qualityWindowLabel} from '../labels';
export default function Status() {
  const mobile=Grid.useBreakpoint().md===false;
  const query=useStatus(), data=query.data;
  const rows=Object.entries(data?.collection||{}).map(([name,value])=>({name,...value,bytes:data?.database.table_bytes?.[name]}));
  const latest=rows.some(row=>row.latest_time != null);
  const columns = [
    {title:'数据流',dataIndex:'name',render:streamLabel},
    {title:'保留记录（估算）',dataIndex:'count',width:mobile?112:undefined,align:'right' as const,render:number,sorter:(a:typeof rows[number],b:typeof rows[number])=>a.count-b.count,className:'numeric'},
    ...(latest ? [{title:'最近采集时间',dataIndex:'latest_time',render:timestamp,responsive:['md' as const]}] : []),
    {title:'存储量',dataIndex:'bytes',width:mobile?84:undefined,align:'right' as const,render:bytes,className:'numeric'},
  ];
  return <><QueryNotice query={query}/>{query.isPending ? <Skeleton active/> : <>
    <div className="metric-strip">{[
      ['质量评分',data?.quality_score == null ? '暂无数据' : `${number(data.quality_score)}%`],
      ['数据库连接',number(data?.database.connections)],['Redis 内存',bytes(data?.redis.used_memory)],['Redis 键数',number(data?.redis.keys)],
    ].map(([label,value])=><div key={label}><span>{label}</span><b className="numeric">{value}</b></div>)}</div>
    <section className="panel"><h2 className="panel-heading">采集与存储</h2><Table className="mobile-key-table" size="small" rowKey="name" dataSource={rows} columns={columns} scroll={mobile?undefined:{x:480}} tableLayout={mobile?'fixed':'auto'} expandable={mobile&&latest?{columnWidth:24,expandedRowRender:row=><p className="event-details">最近采集时间：{timestamp(row.latest_time)}（本地）</p>}:undefined} pagination={{pageSize:10,hideOnSinglePage:true}} locale={{emptyText:<Empty description="暂无采集统计，请稍后刷新或检查采集服务"/>}}/></section>
    <p className="note">统计为估算值；评分窗口：{qualityWindowLabel(data?.quality_window || '24h')}。快照：{timestamp(data?.time)}（本地）。</p>
  </>}</>;
}
