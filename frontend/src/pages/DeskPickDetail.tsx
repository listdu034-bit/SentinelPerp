import { useQuery } from '@tanstack/react-query';
import { Link } from 'react-router-dom';
import { authHttp } from '../auth';
import {
  beijing,
  coin,
  formatPickPct,
  fundingPercent,
  price,
  retTone,
  v8CyclePhaseLabel,
  v8CycleStatusLabel,
  v8ExitReasonLabel,
  v8OkxStatusDisplay,
  v8ShadowStateLabel,
  v8StateDisplay,
  type DeskPickDetailResponse,
  type V8TradeSummary,
} from './deskData';

export function useDeskPickDetail(pickId: number | null) {
  return useQuery({
    queryKey: ['desk-pick-detail', pickId],
    queryFn: async ({ signal }) =>
      (await authHttp.get<DeskPickDetailResponse>(`/api/desk/picks/${pickId}`, { signal })).data,
    enabled: pickId != null,
    refetchInterval: 60_000,
    refetchIntervalInBackground: false,
    retry: false,
  });
}

function asNum(val: unknown): number | null {
  return typeof val === 'number' && Number.isFinite(val) ? val : null;
}

export default function DeskPickDetail({
  pickId,
  fallbackPick,
  onClose,
}: {
  pickId: number;
  fallbackPick?: V8TradeSummary;
  onClose: () => void;
}) {
  const query = useDeskPickDetail(pickId);
  const trade = query.data?.trade ?? fallbackPick;

  if (!trade) {
    return (
      <section className="dn-panel dn-pick-detail" aria-label="选币详情">
        <div className="dn-panel-head">
          <h2>◆ 选币详情</h2>
          <button
            type="button"
            className="dn-pick-detail-close"
            aria-label="关闭选币详情"
            onClick={onClose}
          >
            ×
          </button>
        </div>
        <div className="dn-panel-body">
          <p className="dn-empty" role={query.isError ? 'alert' : 'status'}>
            {query.isError ? '选币详情加载失败' : '加载选币详情…'}
          </p>
        </div>
      </section>
    );
  }

  const badge = v8StateDisplay(trade);
  const okxChip = v8OkxStatusDisplay(trade.okx_status);
  const feats = trade.entry_features ?? {};
  const oiVal = asNum(feats.oi);
  const oi24 = asNum(feats.oi_24h_pct);
  const oi1h = asNum(feats.oi_1h_pct);
  const fundRate = asNum(feats.funding_rate);
  const basisLast = asNum(feats.basis_last);
  const accLs = asNum(feats.account_ls_ratio);
  const topAccLs = asNum(feats.top_account_ls_ratio);
  const topPosLs = asNum(feats.top_position_ls_ratio);

  return (
    <section className="dn-panel dn-pick-detail" aria-label="选币详情">
      <div className="dn-panel-head">
        <div className="dn-pick-id">
          <span className="dn-pick-dir is-short">做空</span>
          <h2>{coin(trade.symbol)}</h2>
          <span className={`dn-pick-bc-chip is-${badge.tone}`}>{badge.label}</span>
          <span
            className={`dn-pick-bc-chip is-${okxChip.tone}`}
            data-okx-status={trade.okx_status ?? 'unknown'}
            title={trade.okx_symbol ? `OKX: ${trade.okx_symbol}` : undefined}
          >
            {okxChip.label}
          </span>
          {trade.exit_late && (
            <span className="dn-pick-bc-chip is-warn">重启补判离场</span>
          )}
        </div>
        <div className="dn-pick-detail-actions">
          <Link
            to={`/markets/${encodeURIComponent(trade.symbol)}`}
            className="dn-pick-detail-link"
            aria-label={`查看 ${coin(trade.symbol)} 详情`}
          >
            查看 {coin(trade.symbol)} 详情
          </Link>
          <button
            type="button"
            className="dn-pick-detail-close"
            aria-label="关闭选币详情"
            onClick={onClose}
          >
            ×
          </button>
        </div>
      </div>

      <div className="dn-panel-body">
        <div className="dn-pick-v6-summary-bar">
          <span>{trade.reason_text}</span>
          {trade.story_words.length > 0 && (
            <span className="dn-pick-bc-bar">
              {trade.story_words.map(word => (
                <span key={word} className="dn-pick-bc-chip is-muted">
                  {word}
                </span>
              ))}
            </span>
          )}
        </div>

        <div className="dn-pick-detail-grid">
          <div className="dn-pick-detail-left">
            <div className="dn-pick-section-lbl">入场与关键线</div>
            <div className="dn-pick-detail-meta">
              <span>决策：{beijing(trade.decision_bar, true)} · {price(trade.decision_close)}</span>
              <span>
                成交：{trade.entry_bar ? beijing(trade.entry_bar, true) : '待成交'} ·{' '}
                {price(trade.entry_price)}
              </span>
              <span>
                平仓：{trade.exit_bar ? beijing(trade.exit_bar, true) : '未平'} ·{' '}
                {price(trade.exit_price)}
              </span>
              <span>平仓原因：{v8ExitReasonLabel(trade.exit_reason, trade.cancel_reason)}</span>
              <span>48 小时最高：{price(trade.high_48h)}（{beijing(trade.high_48h_bar, true)}）</span>
              <span>72 小时最低：{price(trade.low_72h)}（{beijing(trade.low_72h_bar, true)}）</span>
              <span>上次转弱：{beijing(trade.weak_k_bar, true)}</span>
              <span>
                认错线：{price(trade.rebound_high)}
                {trade.rebound_gap_pct != null
                  ? `（距成交 ${formatPickPct(trade.rebound_gap_pct, 2)}）`
                  : ''}
              </span>
              <span>
                持有区间：低 {price(trade.min_close_held)} / 高 {price(trade.max_close_held)}
              </span>
            </div>

            <div className="dn-pick-section-lbl">决策当下特征</div>
            <div className="dn-pick-detail-meta">
              <span>
                持仓：{oiVal != null ? oiVal.toLocaleString('en-US') : '—'}（24 小时{' '}
                {formatPickPct(oi24, 1)} / 1 小时 {formatPickPct(oi1h, 2)}）
              </span>
              <span>资金费率：{fundingPercent(fundRate)}</span>
              <span>基差：{basisLast != null ? `${basisLast.toFixed(1)} 基点` : '—'}</span>
              <span>账户多空比：{accLs != null ? accLs.toFixed(2) : '—'}</span>
              <span>大户账户比：{topAccLs != null ? topAccLs.toFixed(2) : '—'}</span>
              <span>大户持仓比：{topPosLs != null ? topPosLs.toFixed(2) : '—'}</span>
            </div>
          </div>

          <div className="dn-pick-detail-right">
            <div className="dn-pick-section-lbl">收益与大盘对比</div>
            <div className="dn-pick-detail-meta">
              <span>
                没扣费用：
                <strong className={retTone(trade.gross_return_pct)}>
                  {formatPickPct(trade.gross_return_pct, 2)}
                </strong>
              </span>
              <span>双边手续费：−{trade.fee_pct.toFixed(2)}%</span>
              <span>
                已结资金费：
                {trade.funding_resolved
                  ? formatPickPct(trade.funding_pct, 3)
                  : '等资金费'}
              </span>
              <span>
                扣完费用：
                <strong className={retTone(trade.result_pct)}>
                  {trade.state === 'closed' && !trade.funding_resolved
                    ? `${formatPickPct(trade.result_pct, 2)}（等资金费）`
                    : formatPickPct(trade.result_pct, 2)}
                </strong>
              </span>
              <span>
                同时空大盘：{formatPickPct(trade.market_short_return_pct, 2)}
                {trade.market_coin_count != null ? `（${trade.market_coin_count} 币）` : ''}
              </span>
              <span>
                比空大盘多赚：
                <strong className={retTone(trade.excess_return_pct)}>
                  {formatPickPct(trade.excess_return_pct, 2)}
                </strong>
              </span>
            </div>

            {trade.funding_settlements.length > 0 && (
              <div className="dn-pick-switches">
                <div className="dn-pick-section-lbl">持仓期间资金费结算明细</div>
                {trade.funding_settlements.map(st => (
                  <div key={st.time} className="dn-pick-switch-row">
                    <span>{beijing(st.time, true)}</span>
                    <span>费率 {(st.rate * 100).toFixed(4)}%</span>
                    <span className={retTone(st.pct)}>空单 {formatPickPct(st.pct, 4)}</span>
                  </div>
                ))}
              </div>
            )}

            <div className="dn-pick-switches">
              <div className="dn-pick-section-lbl">另一条认错线（12 小时最高，只作对比）</div>
              <div className="dn-pick-detail-meta">
                <span>价格：{price(trade.shadow_rebound_high)}</span>
                <span>状态：{v8ShadowStateLabel(trade.shadow_state)}</span>
                {trade.shadow_exit_bar && (
                  <span>
                    按它平仓：{beijing(trade.shadow_exit_bar, true)} ·{' '}
                    {price(trade.shadow_exit_price)}（
                    {v8ExitReasonLabel(trade.shadow_exit_reason)}，扣完费用{' '}
                    {formatPickPct(trade.shadow_net_return_pct, 2)}）
                  </span>
                )}
              </div>
            </div>

            <div className="dn-pick-switches">
              <div className="dn-pick-section-lbl">周期库记录</div>
              <div className="dn-pick-detail-meta">
                <span>
                  入场周期：
                  {trade.entry_cycle_id != null ? (
                    <Link
                      to={`/library/cycles/${trade.entry_cycle_id}`}
                      className="dn-pick-cycle-link"
                    >
                      #{trade.entry_cycle_id}
                    </Link>
                  ) : (
                    '无'
                  )}{' '}
                  · {v8CycleStatusLabel(trade.entry_cycle_status)} ·{' '}
                  {v8CyclePhaseLabel(trade.entry_cycle_phase)}
                </span>
                <span>
                  当前周期：
                  {trade.cycle_id != null ? (
                    <Link
                      to={`/library/cycles/${trade.cycle_id}`}
                      className="dn-pick-cycle-link"
                    >
                      #{trade.cycle_id}
                    </Link>
                  ) : (
                    '无'
                  )}{' '}
                  · {v8CycleStatusLabel(trade.cycle_status)} ·{' '}
                  {v8CyclePhaseLabel(trade.cycle_phase)}
                </span>
              </div>
            </div>
          </div>
        </div>
      </div>
    </section>
  );
}
