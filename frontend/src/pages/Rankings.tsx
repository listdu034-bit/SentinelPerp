import { useState } from "react";
import { Button, Segmented, Space, Table, Tooltip, message } from "antd";
import { Link } from "react-router-dom";
import { demoMode, useAnalyses, useCreateAnalysis, type Window } from "../m2";
import { useRankingWindow } from "../rankingWindow";
import { useMarket } from "../market";
import { errorMessage } from "../api";
import { compact, percent, price, timestamp } from "../format";
import ContractName from "../components/ContractName";
import M2Notice from "../components/M2Notice";
import QueryNotice from "../components/QueryNotice";
import {taskLabel} from '../labels';

type Row = {
  symbol: string;
  change_percent: number | null;
  last_price?: number | null;
  volume_24h?: number | null;
};
export function filterRanking(rows: Row[], key: "gainers" | "losers") {
  return rows.filter(row => row.change_percent != null && Number.isFinite(row.change_percent) &&
    (key === "gainers" ? row.change_percent >= 0 : row.change_percent < 0));
}

export default function Rankings() {
  const query = useMarket();
  const [timeframe, setTimeframe] = useState<Window>("24h");
  const tasks = useAnalyses();
  const create = useCreateAnalysis();
  const [feedback, context] = message.useMessage();
  const snapshot = demoMode
    ? {
        gainers: [
          { symbol: "BTC-USDT-SWAP", change_percent: 5.2 },
          { symbol: "ETH-USDT-SWAP", change_percent: 3.1 },
        ],
        losers: [{ symbol: "SOL-USDT-SWAP", change_percent: -2.1 }],
      }
    : query.data;
  const all: Row[] = [...(snapshot?.gainers || []), ...(snapshot?.losers || [])];
  const windowQuery = useRankingWindow(all, demoMode ? "24h" : timeframe);
  const data = (key: "gainers" | "losers"): Row[] => {
    if (demoMode) {
      return (snapshot?.[key] || []).map(row => ({
        ...row,
        change_percent: row.change_percent! *
          (timeframe === "1h" ? 0.1 : timeframe === "4h" ? 0.4 : 1),
      }));
    }
    if (timeframe === "24h") return snapshot?.[key] || [];
    return (windowQuery.data || [])
      .filter(row => row.change_percent != null &&
        (key === "gainers" ? row.change_percent >= 0 : row.change_percent < 0))
      .sort((a, b) => key === "gainers"
        ? b.change_percent! - a.change_percent!
        : a.change_percent! - b.change_percent!)
      .map(row => ({ ...all.find(item => item.symbol === row.symbol), ...row }));
  };
  const gainers = filterRanking(data("gainers"), "gainers");
  const losers = filterRanking(data("losers"), "losers");
  const maximum = Math.max(1, ...[...gainers, ...losers]
    .map(row => Math.abs(row.change_percent ?? 0)));

  return (
    <>
      {context}
      <M2Notice />
      <div className="toolbar">
        <Segmented
          aria-label="榜单时间窗口"
          value={timeframe}
          options={["1h", "4h", "24h"]}
          onChange={value => setTimeframe(value as Window)}
        />
        <span className="note">
          OKX USDT 永续 · 快照 {timestamp(query.data?.time)}（本地时间）
        </span>
      </div>
      <QueryNotice query={query} />
      <QueryNotice query={tasks} />
      {timeframe !== "24h" && <QueryNotice query={windowQuery} />}
      <div className="ranking-grid">
        {(["gainers", "losers"] as const).map(key => (
          <section className="panel" key={key}>
            <h2 className="panel-heading">
              {key === "gainers" ? "涨幅榜" : "跌幅榜"}
            </h2>
            <Table<Row>
              size="small"
              rowKey="symbol"
              dataSource={key === "gainers" ? gainers : losers}
              loading={timeframe !== "24h" && windowQuery.isFetching}
              pagination={false}
              locale={{ emptyText: "等待市场快照，或当前没有 K 线数据" }}
              columns={[
                {
                  title: "合约", dataIndex: "symbol",
                  render: symbol => (
                    <Link aria-label={symbol} to={`/markets/${encodeURIComponent(symbol)}`}>
                      <ContractName symbol={symbol} compactOnMobile />
                    </Link>
                  ),
                },
                {
                  title: "最新价", dataIndex: "last_price", align: "right",
                  className: "numeric", render: price,
                },
                {
                  title: `${timeframe} 涨跌幅`, dataIndex: "change_percent",
                  align: "right", className: "numeric",
                  sorter: (a, b) => (a.change_percent ?? -Infinity) - (b.change_percent ?? -Infinity),
                  render: (value: number | null) => (
                    <span className={value == null ? "" : value >= 0 ? "up" : "down"}>
                      {value != null && (
                        <span className="change-bar" aria-hidden="true">
                          <span style={{ width: `${Math.abs(value) / maximum * 100}%` }} />
                        </span>
                      )}
                      {percent(value)}
                    </span>
                  ),
                },
                {
                  title: "24h 成交量（张）", dataIndex: "volume_24h",
                  responsive: ["md"], align: "right", className: "numeric", render: compact,
                },
                {
                  title: <span className="sr-only">分析</span>,
                  render: (_, row) => {
                    const task = tasks.data?.find(task =>
                      task.symbol === row.symbol && task.timeframe === timeframe);
                    return (
                      <Space size={0}>
                        <Button
                          type="link"
                          size="small"
                          loading={create.isPending && create.variables?.symbol === row.symbol}
                          disabled={create.isPending || task?.status === "pending" || task?.status === "running"}
                          onClick={() => create.mutate(
                            { symbol: row.symbol, timeframe },
                            {
                              onSuccess: () => void feedback.success("已添加分析任务"),
                              onError: error => void feedback.error(errorMessage(error)),
                            },
                          )}
                        >分析</Button>
                        {task && (
                          <Tooltip title={taskLabel(task.status)}>
                            <Link to={`/feature-analysis?id=${encodeURIComponent(task.id)}`}>
                              查看分析
                            </Link>
                          </Tooltip>
                        )}
                      </Space>
                    );
                  },
                },
              ]}
            />
          </section>
        ))}
      </div>
      {timeframe !== "24h" && <p className="note">1h/4h 仅对当前快照合约重新计算；最新价与成交量均来自 24h 快照。</p>}
    </>
  );
}
