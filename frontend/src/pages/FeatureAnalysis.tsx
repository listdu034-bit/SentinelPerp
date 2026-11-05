import { useState } from "react";
import { useSearchParams } from "react-router-dom";
import { useMutation, useQuery } from "@tanstack/react-query";
import {
  Alert,
  Button,
  Card,
  Empty,
  Form,
  Input,
  Rate,
  Select,
  Space,
  Table,
  Timeline,
  Typography,
  message,
  Skeleton,
} from "antd";
import { errorMessage, get } from "../api";
import type {CandleResponse, Page} from '../types';
import {
  demoMode,
  saveCase,
  useAnalyses,
  useAnalysis,
  type Analysis,
  type SaveCase,
} from "../m2";
import { shortTime } from "../format";
import { phaseLabel, turningLabel } from '../labels';
import {translateBackendError} from '../errorMessages';
import CandleChart from '../components/CandleChart';
import ContractName from '../components/ContractName';
import StatusTag from '../components/StatusTag';
import QueryNotice from "../components/QueryNotice";
import AnalysisProgress from "../components/AnalysisProgress";
import M2Notice from "../components/M2Notice";
export default function FeatureAnalysis() {
  const [params, setParams] = useSearchParams();
  const id = params.get("id") || undefined;
  const list = useAnalyses();
  const detail = useAnalysis(id);
  const [saved, setSaved] = useState<string[]>([]);
  const [feedback, context] = message.useMessage();
  const save = useMutation({
    mutationFn: (values: SaveCase) => saveCase(values),
    onSuccess: (_, values) => {
      setSaved((previous) => [...previous, values.task_id]);
      void feedback.success("案例已保存到特征库");
    },
    onError: (error) => void feedback.error(errorMessage(error)),
  });
  const task = detail.data;
  const candles = useQuery({queryKey:['analysis-candles',id,task?.start_time,task?.end_time],enabled:!!task?.result,
    queryFn:({signal})=>get<Page<CandleResponse>>(`/candles/${encodeURIComponent(task!.symbol)}`,signal,{interval:'5m',size:500,start_time:task!.start_time,end_time:task!.end_time})});
  return (
    <>
      {context}
      <M2Notice />
      <QueryNotice query={list} />
      <div className="analysis-layout"><section className="panel"><h2 className="panel-heading">分析任务</h2>
        {list.isPending ? <Skeleton active/> :
        <Table<Analysis>
          size="small"
          rowKey="id"
          dataSource={list.data || []}
          scroll={{ x: 410 }}
          rowClassName={row => row.id === id ? 'selected-row' : ''}
          onRow={row => ({onClick:()=>setParams(previous=>{const next=new URLSearchParams(previous);next.set('id',row.id);return next;}),tabIndex:0,onKeyDown:event=>{if(event.target===event.currentTarget && (event.key==='Enter'||event.key===' ')){event.preventDefault();setParams(previous=>{const next=new URLSearchParams(previous);next.set('id',row.id);return next;});}}})}
          locale={{emptyText:'暂无分析任务，请到涨跌幅榜单添加合约分析'}}
          pagination={{ pageSize: 10, hideOnSinglePage:true }}
          columns={[
            { title: "合约", dataIndex: "symbol",render:symbol=><ContractName symbol={symbol} compactOnMobile/> },
            { title: "窗口", dataIndex: "timeframe" },
            {
              title: "状态",
              render: (_, row) => <AnalysisProgress task={row} />,
            },
            { title: "创建时间（本地）", dataIndex: "created_at", render: value=>shortTime(value) },
          ]}
        />}
      </section><section className="analysis-detail">
      {id ? (
        <Space direction="vertical" style={{ width: "100%" }}>
          <QueryNotice query={detail} />
          <Card
            title={task ? `${task.symbol} · AI 分析结果` : "AI 分析结果"}
          >
            {detail.isPending && <Skeleton active/>}
            {task && <AnalysisProgress task={task} />}
            {task?.status === "failed" && (
              <Alert
                type="warning"
                showIcon
                message={<>{translateBackendError(task.error || "分析失败")}；请到榜单重新提交分析。</>}
              />
            )}
            {task?.result ? (
              <>
                <Typography.Paragraph style={{ marginTop: 16 }}>
                  {task.result.summary}
                </Typography.Paragraph>
                <QueryNotice query={candles}/>
                {candles.isPending ? <Skeleton active/> : candles.data?.items.length ? <CandleChart rows={candles.data.items} phases={task.result.phases}/> : <Empty description="暂无 K 线数据，请稍后刷新；阶段分析仍可查看"/>}
                <Typography.Title level={4}>市场阶段</Typography.Title>
                <Timeline
                  items={task.result.phases.map((phase) => ({
                    children: (
                      <div className="phase-entry">
                        <div className="phase-meta"><StatusTag value={phase.stage} label={phaseLabel(phase.stage)}/><span>{shortTime(phase.start_time)} — {shortTime(phase.end_time)}</span><span>置信度：{phase.confidence == null ? '—' : `${Math.round(phase.confidence*100)}%`}</span></div>
                        <p>{phase.description}</p>
                      </div>
                    ),
                  }))}
                />
                <Typography.Title level={4}>关键转折点</Typography.Title>
                <Timeline
                  items={task.result.turning_points.map((point) => ({
                    children: `${shortTime(point.time)} · ${turningLabel(point.kind)} · ${point.description}`,
                  }))}
                />
                <Form
                  key={id}
                  layout="vertical"
                  initialValues={{
                    title: `${task.symbol} 特征案例`,
                    outcome: null,
                    rating: demoMode ? 3 : undefined,
                    tags: [],
                  }}
                  onFinish={(values) =>
                    save.mutate({
                      ...values,
                      task_id: id,
                      outcome: values.outcome ?? null,
                    })
                  }
                >
                  <Form.Item
                    name="title"
                    label="案例名称"
                    rules={[{ required: true, whitespace: true, max: 200 }]}
                  >
                    <Input maxLength={200} />
                  </Form.Item>
                  <Form.Item name="outcome" label="历史结果标注">
                    <Select
                      aria-label="历史结果标注"
                      options={[
                        { value: "success", label: "成功" },
                        { value: "failure", label: "失败" },
                      ]}
                      allowClear
                      placeholder="未标注"
                    />
                  </Form.Item>
                  {!demoMode && (
                    <Alert
                      type="info"
                      showIcon
                      message="当前 API 支持名称及历史结果；评分和标签待后端支持，暂不可保存。"
                    />
                  )}
                  <Form.Item
                    name="rating"
                    label="案例评分"
                    rules={[
                      {
                        required: demoMode,
                        type: "number",
                        min: 1,
                        message: "请至少选择 1 星",
                      },
                    ]}
                  >
                    <Rate disabled={!demoMode} />
                  </Form.Item>
                  <Form.Item
                    name="tags"
                    label="标签"
                    rules={[{ type: "array", max: 10 }]}
                  >
                    <Select
                      disabled={!demoMode}
                      mode="tags"
                      aria-label="案例标签"
                      tokenSeparators={[","]}
                      options={["突破", "吸筹", "拉升", "派发", "下跌"].map(
                        (value) => ({ value }),
                      )}
                    />
                  </Form.Item>

                  <Button
                    type="primary"
                    htmlType="submit"
                    loading={save.isPending}
                    disabled={saved.includes(id)}
                  >
                    {" "}
                    {saved.includes(id) ? "已保存" : "保存到特征库"}
                  </Button>
                </Form>
              </>
            ) : (
              task &&
              task.status !== "failed" && (
                <Empty description="分析完成后显示阶段与转折点，进度自动更新" />
              )
            )}
          </Card>
        </Space>
      ) : (
        <Empty
          style={{ marginTop: 24 }}
          description="选择左侧任务查看分析结果"
        />
      )}
      </section></div>
    </>
  );
}
