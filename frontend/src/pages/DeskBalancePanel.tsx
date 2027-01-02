import { Fragment, useState } from 'react';
import { useQuery } from '@tanstack/react-query';
import { Link } from 'react-router-dom';
import { authHttp } from '../auth';
import {
  balanceRanges,
  beijing,
  formatBalanceUsdt,
  formatExchangeBalanceChip,
  formatSignedBalanceUsdt,
  linePath,
  retTone,
  signedPercent,
  type BalanceRange,
  type DeskBalanceData,
} from './deskData';

const WIDTH = 460;
const TOP = 12;
const BOTTOM = 110;
const PAD_X = 6;
const MID_Y = (TOP + BOTTOM) / 2;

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
    refetchInterval: 15_000,
    refetchIntervalInBackground: false,
    retry: false,
  });
}

function BalanceCurve({ data }: { data: DeskBalanceData }) {
  const { points } = data;
  const equities = points.map(p => p.equity);
  const validIndices: number[] = [];
  for (let i = 0; i < equities.length; i += 1) {
    if (equities[i] != null && Number.isFinite(equities[i])) {
      validIndices.push(i);
    }
  }
  const validCount = validIndices.length;
  if (validCount === 0) {
    return (
      <p className="dn-empty dn-balance-wait" role="status">
        已连接交易所，等待余额快照（每分钟记录一次）
      </p>
    );
  }

  const firstIdx = validIndices[0];
  const lastIdx = validIndices[validIndices.length - 1];
  const tStart = Date.parse(points[firstIdx]?.time ?? '');
  const tEnd = Date.parse(points[lastIdx]?.time ?? '');
  const xAt = (index: number) => {
    const ms = Date.parse(points[index]?.time ?? '');
    if (
      !Number.isFinite(ms)
      || !Number.isFinite(tStart)
      || !Number.isFinite(tEnd)
      || tEnd <= tStart
    ) {
      return WIDTH / 2;
    }
    return ((ms - tStart) / (tEnd - tStart)) * (WIDTH - PAD_X * 2) + PAD_X;
  };

  const known = validIndices.map(i => equities[i] as number);
  const lo = data.lo != null && Number.isFinite(data.lo)
    ? Math.min(data.lo, ...known)
    : Math.min(...known);
  const hi = data.hi != null && Number.isFinite(data.hi)
    ? Math.max(data.hi, ...known)
    : Math.max(...known);
  const spread = hi - lo;
  const yOf = (val: number) =>
    spread === 0 ? MID_Y : BOTTOM - ((val - lo) / spread) * (BOTTOM - TOP);

  const path = validCount >= 2
    ? linePath(equities, xAt, TOP, BOTTOM, { lo, hi })
    : '';
  const lastX = xAt(lastIdx);
  const lastY = yOf(equities[lastIdx] as number);
  const isolatedIndices = validIndices.filter(
    i => i !== lastIdx
      && (i === 0 || equities[i - 1] == null)
      && (i === equities.length - 1 || equities[i + 1] == null),
  );
  const gridY = [22, 60, 98];

  return (
    <>
      <div className="dn-balance-plot">
        <svg
          className="dn-balance-svg"
          viewBox={`0 0 ${WIDTH} 122`}
          role="img"
          aria-label="全部交易所账户余额曲线"
        >
          {gridY.map(gy => (
            <line key={gy} x1="0" x2={WIDTH} y1={gy} y2={gy} stroke="#0F1C28" />
          ))}
          {validCount >= 2 && path && (
            <path
              d={path}
              fill="none"
              stroke="#2EE6D6"
              strokeWidth="2"
              strokeLinejoin="round"
            />
          )}
          {isolatedIndices.map(idx => (
            <circle
              key={idx}
              cx={xAt(idx)}
              cy={yOf(equities[idx] as number)}
              r="3"
              fill="#2EE6D6"
            />
          ))}
          <circle cx={lastX} cy={lastY} r="3.5" fill="#2EE6D6" />
        </svg>
      </div>
      <div className="dn-chart-axis">
        {validCount === 1 ? (
          <>
            <span>{beijing(points[firstIdx]?.time ?? null, true)}</span>
            <span>刚开始记录</span>
            <span>{beijing(points[firstIdx]?.time ?? null, true)}</span>
          </>
        ) : (
          <>
            <span>{beijing(points[firstIdx]?.time ?? null, true)}</span>
            <span>
              低 {lo.toLocaleString('en-US', { maximumFractionDigits: 2 })} · 高{' '}
              {hi.toLocaleString('en-US', { maximumFractionDigits: 2 })}
            </span>
            <span>{beijing(points[lastIdx]?.time ?? null, true)}</span>
          </>
        )}
      </div>
    </>
  );
}

export default function DeskBalancePanel() {
  const [range, setRange] = useState<BalanceRange>('24h');
  const query = useDeskBalance(range);
  const data = query.data;
  const latest = data?.latest ?? null;
  const exchanges = data?.exchanges ?? [];
  const hasExchangeError = exchanges.some(ex => ex.status === 'error');
  const hasDbError = Boolean(
    data?.configured
    && data.status
    && data.status !== 'ok'
    && data.status !== 'partial_error',
  );

  return (
    <section className="dn-panel dn-balance" aria-label="账户余额">
      <div className="dn-panel-head">
        <h2>
          ◆ 账户余额 <span className="dn-panel-head-sub">· 全部交易所</span>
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
            <p>未连接任何交易所，去设置里填只读密钥</p>
            <Link className="dn-balance-link" to="/settings#exchanges">
              去设置填写只读密钥
            </Link>
          </div>
        ) : (
          <>
            <div className="dn-balance-head">
              <div className="dn-balance-eq-row">
                <span className="dn-balance-eq-group">
                  <span className="dn-balance-eq" data-balance-metric="equity">
                    {formatBalanceUsdt(latest?.equity)}
                  </span>
                  {hasExchangeError && latest?.time && (
                    <span className="dn-balance-asof">
                      最后完整 {beijing(latest.time)}
                    </span>
                  )}
                </span>
                <span
                  className={`dn-balance-chg ${retTone(data.change_usdt)}`}
                  title="含充值、提现"
                >
                  {formatSignedBalanceUsdt(data.change_usdt)}
                  {data.change_pct != null
                    ? ` (${signedPercent(data.change_pct, 1)})`
                    : ''}
                </span>
              </div>
              {exchanges.length > 0 && (
                <div
                  className="dn-balance-exchanges"
                  role="group"
                  aria-label="各交易所余额"
                >
                  {exchanges.map((ex, idx) => {
                    const chip = formatExchangeBalanceChip(ex);
                    return (
                      <Fragment key={ex.id}>
                        {idx > 0 && (
                          <span className="dn-balance-sep" aria-hidden="true">
                            ·
                          </span>
                        )}
                        <span
                          className={
                            chip.tone === 'err'
                              ? 'dn-balance-ex-err'
                              : chip.tone === 'muted'
                                ? 'dn-muted'
                                : undefined
                          }
                          data-balance-exchange={ex.id}
                        >
                          {chip.text}
                        </span>
                      </Fragment>
                    );
                  })}
                </div>
              )}
              {hasDbError && (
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
