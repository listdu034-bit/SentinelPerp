import { useState } from 'react';
import { useQuery } from '@tanstack/react-query';
import { Link } from 'react-router-dom';
import { authHttp } from '../auth';
import { linePath } from './DeskChart';
import {
  balanceRanges,
  beijing,
  formatBalanceUsdt,
  formatSignedBalanceUsdt,
  retTone,
  signedPercent,
  type BalanceRange,
  type DeskBalanceData,
} from './deskData';

const WIDTH = 460;
const TOP = 12;
const BOTTOM = 110;

export function useDeskBalance(range: BalanceRange) {
  return useQuery({
    queryKey: ['desk-balance', range],
    queryFn: async ({ signal }) =>
      (
        await authHttp.get<DeskBalanceData>('/api/desk/balance', {
          signal,
          params: { range },
        })
      ).data,
    refetchInterval: 60_000,
    refetchIntervalInBackground: false,
    retry: false,
  });
}

function BalanceCurve({ data }: { data: DeskBalanceData }) {
  const { points } = data;
  const equities = points.map(p => p.equity);
  const validCount = equities.filter((v): v is number => v != null).length;
  if (validCount === 0) {
    return (
      <p className="dn-empty dn-balance-wait" role="status">
        已连接币安，等待余额快照（每 5 分钟记录一次）
      </p>
    );
  }

  const x = (index: number) =>
    points.length <= 1
      ? WIDTH / 2
      : (index / (points.length - 1)) * (WIDTH - 12) + 6;
  const path = linePath(equities, x, TOP, BOTTOM);
  const firstIdx = equities.findIndex(v => v != null);
  const lastIdx = equities.length - 1 - [...equities].reverse().findIndex(v => v != null);
  const lastX = x(lastIdx);
  const known = equities.filter((v): v is number => v != null);
  const lo = Math.min(...known);
  const hi = Math.max(...known);
  const spread = hi - lo;
  const lastVal = equities[lastIdx] ?? 0;
  const lastY =
    spread === 0 ? (TOP + BOTTOM) / 2 : BOTTOM - ((lastVal - lo) / spread) * (BOTTOM - TOP);
  const gridY = [22, 60, 98];

  return (
    <>
      <div className="dn-balance-plot">
        <svg
          className="dn-balance-svg"
          viewBox={`0 0 ${WIDTH} 122`}
          role="img"
          aria-label="币安账户余额曲线"
        >
          {gridY.map(gy => (
            <line key={gy} x1="0" x2={WIDTH} y1={gy} y2={gy} stroke="#0F1C28" />
          ))}
          {validCount >= 2 && path && (
            <path d={path} fill="none" stroke="#2EE6D6" strokeWidth="2" strokeLinejoin="round" />
          )}
          <circle cx={lastX} cy={lastY} r="3.5" fill="#2EE6D6" />
        </svg>
      </div>
      <div className="dn-chart-axis">
        <span>{beijing(points[firstIdx]?.time ?? null, true)}</span>
        <span>
          低 {lo.toLocaleString('en-US', { maximumFractionDigits: 2 })} · 高{' '}
          {hi.toLocaleString('en-US', { maximumFractionDigits: 2 })}
        </span>
        <span>{beijing(points[lastIdx]?.time ?? null, true)}</span>
      </div>
    </>
  );
}

export default function DeskBalancePanel() {
  const [range, setRange] = useState<BalanceRange>('24h');
  const query = useDeskBalance(range);
  const data = query.data;
  const latest = data?.latest ?? null;
  const hasErrorStatus = Boolean(data?.status && data.status !== 'ok' && data.configured);

  return (
    <section className="dn-panel dn-balance" aria-label="账户余额">
      <div className="dn-panel-head">
        <h2>
          ◆ 账户余额 <span className="dn-panel-head-sub">· 币安</span>
        </h2>
        <div className="dn-bar-group" role="group" aria-label="余额时间范围">
          {balanceRanges.map(opt => (
            <button
              type="button"
              key={opt.key}
              className="dn-bar-btn"
              aria-pressed={range === opt.key}
              onClick={() => setRange(opt.key)}
            >
              {opt.label}
            </button>
          ))}
        </div>
      </div>
      <div className="dn-panel-body dn-balance-body">
        {query.isError ? (
          <p className="dn-empty" role="alert">账户余额加载失败</p>
        ) : !data ? (
          <p className="dn-empty" role="status">加载账户余额…</p>
        ) : !data.configured ? (
          <div className="dn-balance-empty" data-balance-state="unconfigured">
            <p>未连接币安账户，去设置里填只读密钥</p>
            <Link className="dn-balance-link" to="/settings#exchanges">
              去设置填写只读密钥
            </Link>
          </div>
        ) : (
          <>
            <div className="dn-balance-head">
              <div className="dn-balance-eq-row">
                <span className="dn-balance-eq" data-balance-metric="equity">
                  {formatBalanceUsdt(latest?.equity)}
                </span>
                <span className={`dn-balance-chg ${retTone(data.change_usdt)}`}>
                  {formatSignedBalanceUsdt(data.change_usdt)}
                  {data.change_pct != null ? ` (${signedPercent(data.change_pct, 1)})` : ''}
                </span>
              </div>
              <div className="dn-balance-sub">
                <span>钱包 {formatBalanceUsdt(latest?.wallet)}</span>
                <span>
                  浮盈{' '}
                  <strong className={retTone(latest?.upl)}>
                    {formatSignedBalanceUsdt(latest?.upl)}
                  </strong>
                </span>
                <span>可用 {formatBalanceUsdt(latest?.available)}</span>
              </div>
              {hasErrorStatus && (
                <p className="dn-balance-err" role="alert">
                  {data.status}
                </p>
              )}
            </div>
            <BalanceCurve data={data} />
          </>
        )}
      </div>
    </section>
  );
}
