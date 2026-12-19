import { useEffect, useState } from 'react';
import { useQuery, useQueryClient } from '@tanstack/react-query';
import { errorMessage } from '../api';
import { authHttp } from '../auth';
import type { AutoOrderSource, LiveAutoLeverage, LiveAutoStatusResponse } from '../types';
import { formatUsdtSigned } from '../pages/slotsData';
import { resolveMaxPositions } from '../pages/orderProgress';
import './liveAutoCard.css';

export const LIVE_AUTO_ENDPOINT = '/api/exchanges/okx/bot/live-auto';
export const LIVE_AUTO_QUERY_KEY = ['okx-live-auto-bot'] as const;
export const LIVE_ARM_CONFIRM_PHRASE = '开启实盘自动交易';

const BANNER_TEXT = '前瞻样本不足（2027-01-25 复查），开启即用真实资金';
const LEVERAGE_OPTIONS: readonly LiveAutoLeverage[] = [1, 2, 3];
const LEVERAGE_WARN_TEXT = '杠杆放大盈亏；做空止损最远 +20%，3 倍以内不会先于止损强平';
const usdtFormat = new Intl.NumberFormat('en-US', { maximumFractionDigits: 2 });

function rulesText(maxPositions: number, capUsdt: number, leverage: LiveAutoLeverage): string {
  return `每仓保证金 = 总权益 ÷ ${maxPositions}（最多 ${capUsdt} USDT）· ${leverage} 倍逐仓 · 持仓价值 = 保证金 × 杠杆 · 最多 ${maxPositions} 仓 · 日亏 3% 自动停（含浮亏）· 做多止损 -10% + 见顶信号 + 48h · 做空止损 前高或 +20% + 48h`;
}

const DISARM_LABELS: Record<string, string> = {
  daily_stop: '日内止损',
  key_invalid: '密钥校验失败',
  key_changed: '密钥已变更',
  exchange_errors: '连续下单失败',
  user_stop: '手动停止',
};

const EXIT_REASON_LABELS: Record<string, string> = {
  sl: '止损',
  tp: '止盈',
  time: '48h 到期',
  signal: '见顶信号',
  manual: '手动平仓',
  liquidation: '强平',
  unknown: '未知',
};

function fmtPx(value: number | null): string {
  if (value == null || !Number.isFinite(value)) return '—';
  return Number(value.toPrecision(6)).toString();
}

function shortSym(symbol: string): string {
  return symbol.replace(/-USDT-SWAP$/, '');
}

function sideLabel(side: 'long' | 'short'): string {
  return side === 'short' ? '做空' : '做多';
}

function exitLabel(reason: string | null, signalLabel: string | null): string {
  if (reason === 'signal' && signalLabel) return `信号·${signalLabel}`;
  if (!reason) return '—';
  return EXIT_REASON_LABELS[reason] ?? reason;
}

function statePillText(bot?: LiveAutoStatusResponse): { text: string; tone: 'armed' | 'stopped' | 'idle' } {
  if (!bot) return { text: '未开启', tone: 'idle' };
  if (bot.armed) return { text: '运行中', tone: 'armed' };
  if (bot.disarm_reason === 'user_stop') {
    return { text: '已停止（手动停止）', tone: 'stopped' };
  }
  if (bot.disarm_reason) {
    const label = DISARM_LABELS[bot.disarm_reason] ?? bot.disarm_reason;
    return { text: `已自动停止（原因: ${label}）`, tone: 'stopped' };
  }
  return { text: '未开启', tone: 'idle' };
}

interface PendingConfirm {
  allowLong: boolean;
  allowShort: boolean;
  orderSource: AutoOrderSource;
  autoLeverage: LiveAutoLeverage;
}

export default function LiveAutoCard({
  totalEq,
  availUsdt,
}: {
  totalEq?: number | null;
  availUsdt?: number | null;
} = {}) {
  const queryClient = useQueryClient();
  const query = useQuery<LiveAutoStatusResponse>({
    queryKey: LIVE_AUTO_QUERY_KEY,
    queryFn: async () => (await authHttp.get<LiveAutoStatusResponse>(LIVE_AUTO_ENDPOINT)).data,
    refetchInterval: 30_000,
    staleTime: 10_000,
    retry: false,
  });
  const bot = query.data;

  const [draftLong, setDraftLong] = useState(false);
  const [draftShort, setDraftShort] = useState(false);
  const [draftSource, setDraftSource] = useState<AutoOrderSource>('jev');
  const [draftLeverage, setDraftLeverage] = useState<LiveAutoLeverage>(1);
  const [confirmModal, setConfirmModal] = useState<PendingConfirm | null>(null);
  const [confirmInput, setConfirmInput] = useState('');
  const [busy, setBusy] = useState(false);
  const [notice, setNotice] = useState<{ kind: 'ok' | 'err'; text: string }>();

  useEffect(() => {
    if (!bot) return;
    setDraftLong(bot.allow_long);
    setDraftShort(bot.allow_short);
    setDraftSource(bot.order_source === 'rule_top2' ? 'rule_top2' : 'jev');
    setDraftLeverage(bot.auto_leverage === 2 || bot.auto_leverage === 3 ? bot.auto_leverage : 1);
  }, [bot?.armed, bot?.allow_long, bot?.allow_short, bot?.order_source, bot?.auto_leverage]);

  const pill = statePillText(bot);
  const hasSide = draftLong || draftShort;
  const needsJevKey = draftSource === 'jev' && !bot?.jev_key_configured;
  const canArm = Boolean(bot?.key_configured) && hasSide && !needsJevKey;
  const capUsdt = bot?.max_notional_usdt ?? 100;
  const maxPositions = resolveMaxPositions(bot);
  const equity =
    totalEq != null && Number.isFinite(totalEq) && totalEq >= 0
      ? totalEq
      : availUsdt != null && Number.isFinite(availUsdt) && availUsdt >= 0
        ? availUsdt
        : null;

  async function submitPut(
    enabled: boolean,
    allowLong: boolean,
    allowShort: boolean,
    orderSource: AutoOrderSource,
    autoLeverage: LiveAutoLeverage,
    confirm?: string,
  ) {
    setBusy(true);
    setNotice(undefined);
    try {
      await authHttp.put(LIVE_AUTO_ENDPOINT, {
        enabled,
        allow_long: allowLong,
        allow_short: allowShort,
        order_source: orderSource,
        auto_leverage: autoLeverage,
        ...(confirm !== undefined ? { confirm } : {}),
      });
      await queryClient.invalidateQueries({ queryKey: LIVE_AUTO_QUERY_KEY });
      setConfirmModal(null);
      setConfirmInput('');
      setNotice({
        kind: 'ok',
        text: enabled ? '已开启实盘自动交易' : '已保存设置',
      });
    } catch (cause) {
      setNotice({ kind: 'err', text: errorMessage(cause) });
    } finally {
      setBusy(false);
    }
  }

  async function handleStop() {
    setBusy(true);
    setNotice(undefined);
    try {
      await authHttp.post(`${LIVE_AUTO_ENDPOINT}/stop`);
      await queryClient.invalidateQueries({ queryKey: LIVE_AUTO_QUERY_KEY });
      setConfirmModal(null);
      setConfirmInput('');
      setNotice({ kind: 'ok', text: '已停止实盘自动交易（已有持仓不会自动平仓）' });
    } catch (cause) {
      setNotice({ kind: 'err', text: errorMessage(cause) });
    } finally {
      setBusy(false);
    }
  }

  function handleSideToggle(side: 'long' | 'short') {
    const nextLong = side === 'long' ? !draftLong : draftLong;
    const nextShort = side === 'short' ? !draftShort : draftShort;
    if (!bot?.armed) {
      setDraftLong(nextLong);
      setDraftShort(nextShort);
      return;
    }
    if (!nextLong && !nextShort) {
      setNotice({ kind: 'err', text: '运行中至少保留一个方向，或点击停止自动交易' });
      return;
    }
    const addingSide = (side === 'long' && nextLong) || (side === 'short' && nextShort);
    if (addingSide) {
      setConfirmInput('');
      setConfirmModal({
        allowLong: nextLong,
        allowShort: nextShort,
        orderSource: draftSource,
        autoLeverage: draftLeverage,
      });
      return;
    }
    void submitPut(true, nextLong, nextShort, draftSource, draftLeverage);
  }

  function handleSourceChange(nextSource: AutoOrderSource) {
    if (nextSource === draftSource) return;
    if (!bot?.armed) {
      setDraftSource(nextSource);
      return;
    }
    setConfirmInput('');
    setConfirmModal({
      allowLong: draftLong,
      allowShort: draftShort,
      orderSource: nextSource,
      autoLeverage: draftLeverage,
    });
  }

  function handleLeverageChange(nextLeverage: LiveAutoLeverage) {
    if (nextLeverage === draftLeverage) return;
    if (!bot?.armed) {
      setDraftLeverage(nextLeverage);
      return;
    }
    setConfirmInput('');
    setConfirmModal({
      allowLong: draftLong,
      allowShort: draftShort,
      orderSource: draftSource,
      autoLeverage: nextLeverage,
    });
  }

  function openArmDialog() {
    setConfirmInput('');
    setConfirmModal({
      allowLong: draftLong,
      allowShort: draftShort,
      orderSource: draftSource,
      autoLeverage: draftLeverage,
    });
  }

  const positions = bot?.positions ?? [];
  const closed = bot?.closed_trades ?? [];

  return (
    <section className="sg-panel live-auto-card" aria-label="实盘自动下单">
      <div className="live-auto-banner" role="note">
        {BANNER_TEXT}
      </div>

      <div className="live-auto-head">
        <div className="live-auto-title-row">
          <h2>实盘自动下单</h2>
          <span
            className={`live-auto-pill${
              pill.tone === 'armed' ? ' is-armed' : pill.tone === 'stopped' ? ' is-stopped' : ''
            }`}
          >
            {pill.text}
          </span>
        </div>
        {bot && (
          <div className="live-auto-actions">
            {!bot.armed && (
              <button
                type="button"
                className="sg-button live-auto-arm-btn"
                disabled={busy || !canArm}
                onClick={openArmDialog}
              >
                开启实盘自动交易
              </button>
            )}
            <button
              type="button"
              className="sg-button live-auto-stop-btn"
              disabled={busy}
              onClick={() => void handleStop()}
            >
              停止自动交易
            </button>
          </div>
        )}
      </div>

      <p className="live-auto-rules">{rulesText(maxPositions, capUsdt, draftLeverage)}</p>
      {equity != null && (
        <p className="live-auto-example">
          按当前权益 {usdtFormat.format(equity)} USDT：每仓保证金约{' '}
          {usdtFormat.format(Math.min(equity / maxPositions, capUsdt))} USDT
        </p>
      )}
      {draftLeverage > 1 && (
        <p className="live-auto-lev-note" role="note">
          {LEVERAGE_WARN_TEXT}
        </p>
      )}

      {query.isError ? (
        <p className="live-auto-muted" role="status">
          实盘自动下单状态暂不可用
        </p>
      ) : !bot ? (
        <p className="live-auto-muted" role="status">
          正在读取实盘自动下单设置…
        </p>
      ) : (
        <>
          <div className="live-auto-controls">
            <div className="live-auto-group">
              <span className="live-auto-label">允许方向</span>
              <button
                type="button"
                role="switch"
                aria-label="允许做多"
                aria-checked={draftLong}
                className={`live-auto-btn is-long${draftLong ? ' is-active' : ''}`}
                disabled={busy}
                onClick={() => handleSideToggle('long')}
              >
                做多：{draftLong ? '开' : '关'}
              </button>
              <button
                type="button"
                role="switch"
                aria-label="允许做空"
                aria-checked={draftShort}
                className={`live-auto-btn is-short${draftShort ? ' is-active' : ''}`}
                disabled={busy}
                onClick={() => handleSideToggle('short')}
              >
                做空：{draftShort ? '开' : '关'}
              </button>
            </div>

            <div className="live-auto-group" role="radiogroup" aria-label="实盘杠杆倍数">
              <span className="live-auto-label">杠杆</span>
              {LEVERAGE_OPTIONS.map(lev => (
                <button
                  key={lev}
                  type="button"
                  role="radio"
                  aria-checked={draftLeverage === lev}
                  className={`live-auto-btn${draftLeverage === lev ? ' is-active' : ''}`}
                  disabled={busy}
                  onClick={() => handleLeverageChange(lev)}
                >
                  {lev}x
                </button>
              ))}
            </div>

            <div className="live-auto-group" role="radiogroup" aria-label="实盘下单来源">
              <span className="live-auto-label">下单来源</span>
              <button
                type="button"
                role="radio"
                aria-checked={draftSource === 'jev'}
                className={`live-auto-btn${draftSource === 'jev' ? ' is-active' : ''}`}
                disabled={busy}
                onClick={() => handleSourceChange('jev')}
              >
                Jev（默认）
              </button>
              <button
                type="button"
                role="radio"
                aria-checked={draftSource === 'rule_top2'}
                className={`live-auto-btn${draftSource === 'rule_top2' ? ' is-active' : ''}`}
                disabled={busy}
                onClick={() => handleSourceChange('rule_top2')}
              >
                规则前 2
              </button>
            </div>
          </div>

          <div className="live-auto-meta">
            <span>
              当前自动持仓 {bot.open_count}/{maxPositions}
            </span>
            <span>今日已实现 {formatUsdtSigned(bot.today_realized)}</span>
            <span>
              自动浮盈亏 {bot.unrealized_pnl == null ? '—' : formatUsdtSigned(bot.unrealized_pnl)}
            </span>
            {!bot.key_configured && <span className="live-auto-warn">需先配置实盘 OKX 密钥</span>}
            {!hasSide && !bot.armed && (
              <span className="live-auto-warn">请至少开启做多或做空方向后再启动</span>
            )}
            {needsJevKey && (
              <span className="live-auto-warn">未配置 Jev Key，无法以 Jev 来源开启</span>
            )}
          </div>

          {notice && (
            <p className={notice.kind === 'err' ? 'live-auto-warn' : 'live-auto-ok'} role="status">
              {notice.text}
            </p>
          )}

          <h3 className="live-auto-subhead">实盘自动持仓 ({positions.length})</h3>
          {positions.length === 0 ? (
            <p className="live-auto-muted">暂无实盘自动持仓</p>
          ) : (
            <>
              <div className="live-auto-table-wrap">
                <table className="live-auto-table" aria-label="实盘自动持仓">
                  <thead>
                    <tr>
                      <th>合约</th>
                      <th>方向</th>
                      <th>入场价</th>
                      <th>止损价</th>
                      <th>浮盈亏</th>
                      <th>离场状态</th>
                    </tr>
                  </thead>
                  <tbody>
                    {positions.map(pos => (
                      <tr key={pos.id}>
                        <td>{shortSym(pos.symbol)}</td>
                        <td>{sideLabel(pos.side)}</td>
                        <td>{fmtPx(pos.entry_px)}</td>
                        <td>{fmtPx(pos.sl_px)}</td>
                        <td>{pos.pnl_usdt == null ? '—' : formatUsdtSigned(pos.pnl_usdt)}</td>
                        <td>{pos.exit_signal_label || '监控中'}</td>
                      </tr>
                    ))}
                  </tbody>
                </table>
              </div>
              <ul className="live-auto-mobile-list">
                {positions.map(pos => (
                  <li key={pos.id} className="live-auto-item-card">
                    <div className="live-auto-item-head">
                      <span>{shortSym(pos.symbol)}</span>
                      <span>{sideLabel(pos.side)}</span>
                    </div>
                    <dl className="live-auto-item-grid">
                      <div>
                        <dt>入场价</dt>
                        <dd>{fmtPx(pos.entry_px)}</dd>
                      </div>
                      <div>
                        <dt>止损价</dt>
                        <dd>{fmtPx(pos.sl_px)}</dd>
                      </div>
                      <div>
                        <dt>浮盈亏</dt>
                        <dd>{pos.pnl_usdt == null ? '—' : formatUsdtSigned(pos.pnl_usdt)}</dd>
                      </div>
                      <div>
                        <dt>离场状态</dt>
                        <dd>{pos.exit_signal_label || '监控中'}</dd>
                      </div>
                    </dl>
                  </li>
                ))}
              </ul>
            </>
          )}

          <h3 className="live-auto-subhead">近期实盘自动平仓 ({closed.length})</h3>
          {closed.length === 0 ? (
            <p className="live-auto-muted">暂无实盘自动平仓记录</p>
          ) : (
            <>
              <div className="live-auto-table-wrap">
                <table className="live-auto-table" aria-label="近期实盘自动平仓">
                  <thead>
                    <tr>
                      <th>合约</th>
                      <th>方向</th>
                      <th>入场价</th>
                      <th>止损价</th>
                      <th>盈亏</th>
                      <th>平仓原因</th>
                    </tr>
                  </thead>
                  <tbody>
                    {closed.map(tr => (
                      <tr key={tr.id}>
                        <td>{shortSym(tr.symbol)}</td>
                        <td>{sideLabel(tr.side)}</td>
                        <td>{fmtPx(tr.entry_px)}</td>
                        <td>{fmtPx(tr.sl_px)}</td>
                        <td>{tr.pnl_usdt == null ? '—' : formatUsdtSigned(tr.pnl_usdt)}</td>
                        <td>{exitLabel(tr.exit_reason, tr.exit_signal_label)}</td>
                      </tr>
                    ))}
                  </tbody>
                </table>
              </div>
              <ul className="live-auto-mobile-list">
                {closed.map(tr => (
                  <li key={tr.id} className="live-auto-item-card">
                    <div className="live-auto-item-head">
                      <span>{shortSym(tr.symbol)}</span>
                      <span>{sideLabel(tr.side)}</span>
                    </div>
                    <dl className="live-auto-item-grid">
                      <div>
                        <dt>入场价</dt>
                        <dd>{fmtPx(tr.entry_px)}</dd>
                      </div>
                      <div>
                        <dt>止损价</dt>
                        <dd>{fmtPx(tr.sl_px)}</dd>
                      </div>
                      <div>
                        <dt>盈亏</dt>
                        <dd>{tr.pnl_usdt == null ? '—' : formatUsdtSigned(tr.pnl_usdt)}</dd>
                      </div>
                      <div>
                        <dt>平仓原因</dt>
                        <dd>{exitLabel(tr.exit_reason, tr.exit_signal_label)}</dd>
                      </div>
                    </dl>
                  </li>
                ))}
              </ul>
            </>
          )}
        </>
      )}

      {confirmModal && (
        <div className="live-auto-dialog-backdrop">
          <div
            className="live-auto-dialog"
            role="dialog"
            aria-modal="true"
            aria-label="确认开启实盘自动交易"
          >
            <h3>确认开启实盘自动交易</h3>
            <p>{BANNER_TEXT}</p>
            <p>
              方向：
              {[confirmModal.allowLong ? '做多' : null, confirmModal.allowShort ? '做空' : null]
                .filter(Boolean)
                .join(' / ')}
              {' · '}来源：{confirmModal.orderSource === 'jev' ? 'Jev' : '规则前 2'}
              {' · '}每仓 = 总权益 ÷ {maxPositions}（上限 {capUsdt} USDT） · {confirmModal.autoLeverage} 倍逐仓
            </p>
            <label htmlFor="live-auto-confirm-input">
              请输入「{LIVE_ARM_CONFIRM_PHRASE}」确认
            </label>
            <input
              id="live-auto-confirm-input"
              type="text"
              value={confirmInput}
              placeholder={LIVE_ARM_CONFIRM_PHRASE}
              autoComplete="off"
              onChange={e => setConfirmInput(e.target.value)}
            />
            <div className="live-auto-dialog-actions">
              <button
                type="button"
                className="sg-button"
                disabled={busy}
                onClick={() => {
                  setConfirmModal(null);
                  setConfirmInput('');
                }}
              >
                取消
              </button>
              <button
                type="button"
                className="sg-button live-auto-arm-btn"
                disabled={busy || confirmInput.trim() !== LIVE_ARM_CONFIRM_PHRASE}
                onClick={() =>
                  void submitPut(
                    true,
                    confirmModal.allowLong,
                    confirmModal.allowShort,
                    confirmModal.orderSource,
                    confirmModal.autoLeverage,
                    confirmInput.trim(),
                  )
                }
              >
                确认开启
              </button>
            </div>
          </div>
        </div>
      )}
    </section>
  );
}
