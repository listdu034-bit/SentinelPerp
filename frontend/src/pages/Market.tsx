import { useState } from "react";
import { Empty, Input, Segmented, Skeleton, Typography } from "antd";
import { useQuery } from "@tanstack/react-query";
import { useNavigate, useParams } from "react-router-dom";
import { useCandles } from "../api";
import { request, type Feature } from "../m2";
import { compact, fundingPercent, percent, price } from "../format";
import FeatureGroups from '../components/FeatureGroups';
import { windowChange } from "../rankingWindow";
import CandleChart from "../components/CandleChart";
import ContractName from "../components/ContractName";
import QueryNotice from "../components/QueryNotice";
import type { CandleResponse, Interval } from "../types";

export function dailyQuote(rows: CandleResponse[]) {
  const sorted = [...rows]
    .sort((a, b) => Date.parse(a.time) - Date.parse(b.time)).slice(-24);
  if (sorted.length !== 24 || sorted.some((row, i) =>
    !Number.isFinite(Date.parse(row.time)) ||
    ![row.open, row.high, row.low, row.close, row.volume].every(Number.isFinite) ||
    (i > 0 && Date.parse(row.time) - Date.parse(sorted[i - 1].time) !== 3600000))) {
    return null;
  }
  return {
    open: sorted[0].open,
    high: Math.max(...sorted.map(row => row.high)),
    low: Math.min(...sorted.map(row => row.low)),
    volume: sorted.reduce((sum, row) => sum + row.volume, 0),
    change: windowChange(sorted, 24),
  };
}

export default function Market() {
  const { symbol = "BTC-USDT-SWAP" } = useParams();
  const navigate = useNavigate();
  const [interval, setInterval] = useState<Interval>("1m");
  const valid = /^[A-Z0-9]+-USDT-SWAP$/.test(symbol);
  const query = useCandles(symbol, interval);
  const hourly = useCandles(symbol, "1h");
  const features = useQuery({
    queryKey: ["market-feature", symbol],
    enabled: valid,
    queryFn: ({ signal }) => request<Feature[]>(
      "get", `/features/${encodeURIComponent(symbol)}`, { limit: 1 }, signal,
    ),
  });
  const feature = features.data?.[0];
  const value = (key: string) =>
    typeof feature?.[key] === "number" ? feature[key] as number : null;
  const rows = query.data?.items || [];
  const latest = [...rows].sort((a, b) => Date.parse(b.time) - Date.parse(a.time))[0];
  const daily = dailyQuote(hourly.data?.items || []);
  const change = daily?.change;
  const stats = [
    ["24h 开", price(daily?.open)],
    ["24h 高", price(daily?.high)],
    ["24h 低", price(daily?.low)],
    ["24h 成交量（张）", compact(daily?.volume)],
    ["资金费率", fundingPercent(value("funding_rate"))],
    ["持仓（张）", compact(value("oi"))],
  ];

  return (
    <>
      <div className="quote">
        <ContractName symbol={symbol} />
        <span className={`quote-price numeric ${change == null ? "" : change >= 0 ? "up" : "down"}`}>{price(latest?.close)}</span>
        <span className={`numeric ${change == null ? "" : change >= 0 ? "up" : "down"}`}>
          {change == null ? "—" : `${change >= 0 ? "▲" : "▼"} ${percent(change)}`}
        </span>
        {stats.map(([label, text]) => (
          <span className="quote-stat" key={label}><span>{label}</span><b>{text}</b></span>
        ))}
      </div>
      <div className="toolbar">
        <Segmented
          aria-label="K 线周期"
          value={interval}
          options={["1m", "5m", "1h", "1d"]}
          onChange={v => setInterval(v as Interval)}
        />
        <Input.Search
          className="symbol-search"
          key={symbol}
          aria-label="合约代码"
          defaultValue={symbol}
          placeholder="BTC-USDT-SWAP"
          enterButton="查看合约"
          onSearch={value => {
            if (value.trim()) navigate(`/markets/${encodeURIComponent(value.trim().toUpperCase())}`);
          }}
        />
        <span className="note">空心为涨，实心为跌 · 时间为本地时间</span>
      </div>
      {!valid && (
        <Typography.Paragraph type="danger">
          请输入有效合约代码，例如 BTC-USDT-SWAP。
        </Typography.Paragraph>
      )}
      <QueryNotice query={query} />
      <QueryNotice query={hourly} />
      <QueryNotice query={features} />
      <div className="market-grid">
        <section className="panel">
          {query.isPending && valid ? <Skeleton active /> : rows.length
            ? <CandleChart rows={rows} /> : <Empty description="当前窗口没有 K 线数据" />}
          <p className="note">展示最新最多 500 根 K 线。较长周期受后端聚合刷新策略影响。</p>
        </section>
        <aside className="panel">
          <h2 className="panel-heading">
            当前特征{value("quality") != null && ` · 质量 ${Math.round(value("quality")! * 100)}%`}
          </h2>
          {features.isPending && valid ? <Skeleton active /> : !feature
            ? <Empty description="暂无特征数据" />
            : <FeatureGroups feature={feature}/>}
        </aside>
      </div>
    </>
  );
}
