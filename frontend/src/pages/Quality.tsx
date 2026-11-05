import {useState} from 'react';
import {Bar} from '@ant-design/charts';
import {Empty,Grid,Select,Skeleton,Table} from 'antd';
import ContractName from '../components/ContractName';
import {useQualityLogs,useQualitySummary} from '../api';
import QueryNotice from '../components/QueryNotice';
import StatusTag from '../components/StatusTag';
import {clockTime,shortTime} from '../format';
import {dataTypeLabel,issueLabel} from '../labels';
import {color} from '../colors';
import type {QualityLogResponse} from '../types';
export default function Quality() {
  const mobile=Grid.useBreakpoint().md===false;
  const [pagination,setPagination]=useState({page:1,size:20});
  const [severity,setSeverity]=useState<string>();
  const logs=useQualityLogs(pagination.page,pagination.size,severity), summary=useQualitySummary();
  return <><QueryNotice query={summary}/><div className="quality-grid">{(['by_symbol','by_issue_type'] as const).map(key=>{
    const data=Object.entries(summary.data?.[key]||{}).map(([name,count])=>({name:key==='by_issue_type'?issueLabel(name):name,count})).sort((a,b)=>b.count-a.count);
    return <section className="panel" key={key}><h2 className="panel-heading">{key==='by_symbol'?'按合约统计':'按问题类型统计'} · 全部历史</h2><div className="panel-body">{summary.isPending?<Skeleton active/>:data.length?<Bar theme="dark" data={data} xField="name" yField="count" height={Math.max(180,data.length*24)} style={{fill:color('accent'),maxWidth:10}} axis={{x:{title:false,labelFill:color('tx-2'),labelAutoRotate:false},y:{title:false,labelFill:color('tx-2'),gridStroke:color('line')}}} tooltip={{title:'name',items:[{channel:'y',name:'事件数量'}]}}/>:<Empty description="暂无质量事件，采集后可在此查看统计"/>}</div></section>;
  })}</div><section className="panel"><div className="panel-toolbar"><h2>质量事件日志</h2><Select className="severity-filter" aria-label="严重程度" value={severity} placeholder="全部级别" allowClear options={[{value:'warning',label:'警告'},{value:'error',label:'错误'}]} onChange={value=>{setSeverity(value);setPagination(p=>({...p,page:1}));}}/></div>
  <QueryNotice query={logs}/>{logs.isPending?<Skeleton active/>:<Table<QualityLogResponse> className="mobile-key-table" size="small" rowKey="event_id" dataSource={logs.data?.items||[]} scroll={mobile?undefined:{x:680}} tableLayout={mobile?'fixed':'auto'} pagination={{hideOnSinglePage:true,current:pagination.page,pageSize:pagination.size,total:logs.data?.total||0,showSizeChanger:true,onChange:(page,size)=>setPagination({page,size})}} locale={{emptyText:<Empty image={Empty.PRESENTED_IMAGE_SIMPLE} description="当前筛选下没有质量事件，可调整级别或稍后刷新"/>}} expandable={{columnWidth:mobile?24:undefined,expandedRowRender:record=><><p className="event-details">时间：{shortTime(record.time,true)}（本地） · 合约：{record.symbol} · 数据类型：{dataTypeLabel(record.data_type)}</p><pre className="event-details">{JSON.stringify(record.details,null,2)}</pre></>}} columns={[
    {title:'时间（本地）',dataIndex:'time',width:mobile?72:undefined,render:value=>mobile?clockTime(value):shortTime(value,true)}, {title:'合约',dataIndex:'symbol',width:mobile?52:undefined,render:symbol=><ContractName symbol={symbol} compactOnMobile/>}, {title:'数据类型',dataIndex:'data_type',responsive:['md'],render:dataTypeLabel}, {title:'问题类型',dataIndex:'issue_type',render:issueLabel}, {title:'级别',dataIndex:'severity',width:mobile?66:undefined,render:value=><StatusTag value={value}/>},
  ]}/>}</section></>;
}
