import { useEffect, useState } from 'react';
import { useQuery, useQueryClient } from '@tanstack/react-query';
import { errorMessage } from '../api';
import { authHttp } from '../auth';
import type {
  AutoOrderSource,
  LiveAutoLeverage,
  LiveAutoSafeLeverage,
  LiveAutoStatusResponse,
} from '../types';
import { formatUsdtSigned } from '../pages/slotsData';
import './liveAutoCard.css';

export const LIVE_AUTO_ENDPOINT = '/api/exchanges/okx/bot/live-auto';
export const LIVE_AUTO_QUERY_KEY = ['okx-live-auto-bot'] as const;
export const LIVE_ARM_CONFIRM_PHRASE = '开启实盘自动交易';

const BANNER_TEXT = '前瞻样本不足（2027-01-25 复查），开启即用真实资金';
const TRADING_DISABLED_REASON = '当前数据源为币安，OKX 下单已停用';
const DEFAULT_MAX_LEVERAGE = 20;
const DEFAULT_SAFE_LEVERAGE: LiveAutoSafeLeverage = { long: 7, short: 4 };
const BASE_LEVERAGE_TICKS = [1, 3, 5, 10, 20] as const;
const OKX_CAP_NOTE = '实际倍数不超过该币在 OKX 的上限';
const MIN_POSITIONS = 1;
const MAX_POSITIONS = 5;
const MIN_DAILY_LOSS_PCT = 1;
const MAX_DAILY_LOSS_PCT = 20;
const DEFAULT_DAILY_LOSS_PCT = 3;
const MIN_COOLDOWN_HOURS = 1;
const MAX_COOLDOWN_HOURS = 168;
const DEFAULT_COOLDOWN_HOURS = 24;
const usdtFormat = new Intl.NumberFormat('en-US', { maximumFractionDigits: 2 });

function clampInt(raw: number | undefined, min: number, max: number, fallback: number): number {
  if (typeof raw !== 'number' || !Number.isFinite(raw)) return fallback;
  return Math.min(max, Math.max(min, Math.round(raw)));
}

function resolveMaxLeverage(bot?: LiveAutoStatusResponse): number {
  const n = bot?.max_leverage;
  return typeof n === 'number' && Number.isFinite(n) && n >= 1
    ? Math.floor(n)
    : DEFAULT_MAX_LEVERAGE;
}

function resolveSafeLeverage(bot?: LiveAutoStatusResponse): LiveAutoSafeLeverage {
  const s = bot?.safe_leverage;
  return {
    long:
      typeof s?.long === 'number' && Number.isFinite(s.long) && s.long >= 1
        ? Math.floor(s.long)
        : DEFAULT_SAFE_LEVERAGE.long,
    short:
      typeof s?.short === 'number' && Number.isFinite(s.short) && s.short >= 1
        ? Math.floor(s.short)
        : DEFAULT_SAFE_LEVERAGE.short,
  };
}

function clampLeverage(raw: number | undefined, maxLeverage: number): number {
  return clampInt(raw, 1, maxLeverage, 1);
}

function leverageTicks(maxLeverage: number): number[] {
  const ticks: number[] = BASE_LEVERAGE_TICKS.filter(t => t <= maxLeverage);
  if (ticks[ticks.length - 1] !== maxLeverage) ticks.push(maxLeverage);
  return ticks;
}

function sideLeverageWarning(
  side: 'long' | 'short',
  leverage: number,
  safeLimit: number,
): string | null {
  if (leverage <= safeLimit) return null;
  const label = side === 'long' ? '做多' : '做空';
  return `${label}超过 ${safeLimit}x：价格到止损前可能先被强平，亏掉该仓保证金`;
}

function rulesText(
  maxPositions: number,
  longLev: LiveAutoLeverage,
  shortLev: LiveAutoLeverage,
  dailyLossPctInt: number,
  cooldownHours: number,
): string {
  return `每仓保证金 = 总权益 ÷ ${maxPositions}（余额不足按可用）· 做多 ${longLev} 倍 / 做空 ${shortLev} 倍逐仓 · 持仓价值 = 保证金 × 杠杆 · 最多 ${maxPositions} 仓 · 日亏 ${dailyLossPctInt}% 自动停（含浮亏）· 冷却 ${cooldownHours}h · 做多止损 -10% + 见顶信号 + 48h · 做空止损 前高或 +20% + 48h`;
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
  return value.toLocaleString('en-US', { useGrouping: false, maximumSignificantDigits: 6 });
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
  if (bot.trading_disabled || bot.venue === 'binance') {
    return { text: '交易已停用', tone: 'stopped' };
  }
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

interface PendingSettings {
  allowLong: boolean;
  allowShort: boolean;
  orderSource: AutoOrderSource;
  longLeverage: LiveAutoLeverage;
  shortLeverage: LiveAutoLeverage;
  maxPositions: number;
  dailyLossPctInt: number;
  cooldownHours: number;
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
  const [draftLongLev, setDraftLongLev] = useState<LiveAutoLeverage>(1);
  const [draftShortLev, setDraftShortLev] = useState<LiveAutoLeverage>(1);
  const [draftMaxPositions, setDraftMaxPositions] = useState<number>(MAX_POSITIONS);
  const [draftDailyLossPctInt, setDraftDailyLossPctInt] = useState<number>(DEFAULT_DAILY_LOSS_PCT);
  const [draftCooldownHours, setDraftCooldownHours] = useState<number>(DEFAULT_COOLDOWN_HOURS);
  const [confirmModal, setConfirmModal] = useState<PendingSettings | null>(null);
  const [confirmInput, setConfirmInput] = useState('');
  const [busy, setBusy] = useState(false);
  const [notice, setNotice] = useState<{ kind: 'ok' | 'err'; text: string }>();

  const maxLeverage = resolveMaxLeverage(bot);
  const safeLeverage = resolveSafeLeverage(bot);
  const savedSource: AutoOrderSource = bot?.order_source === 'rule_top2' ? 'rule_top2' : 'jev';
  const savedLongLev = clampLeverage(bot?.long_leverage ?? bot?.auto_leverage, maxLeverage);
  const savedShortLev = clampLeverage(bot?.short_leverage ?? bot?.auto_leverage, maxLeverage);
  const savedMaxPositions = clampInt(
    bot?.jev_max_positions ?? bot?.max_positions,
    MIN_POSITIONS,
    MAX_POSITIONS,
    MAX_POSITIONS,
  );
  const savedDailyLossPctInt = clampInt(
    bot?.daily_loss_pct != null ? Math.round(bot.daily_loss_pct * 100) : undefined,
    MIN_DAILY_LOSS_PCT,
    MAX_DAILY_LOSS_PCT,
    DEFAULT_DAILY_LOSS_PCT,
  );
  const savedCooldownHours = clampInt(
    bot?.cooldown_hours,
    MIN_COOLDOWN_HOURS,
    MAX_COOLDOWN_HOURS,
    DEFAULT_COOLDOWN_HOURS,
  );

  useEffect(() => {
    if (!bot) return;
    const cap = resolveMaxLeverage(bot);
    setDraftLong(bot.allow_long);
    setDraftShort(bot.allow_short);
    setDraftSource(bot.order_source === 'rule_top2' ? 'rule_top2' : 'jev');
    setDraftLongLev(clampLeverage(bot.long_leverage ?? bot.auto_leverage, cap));
    setDraftShortLev(clampLeverage(bot.short_leverage ?? bot.auto_leverage, cap));
    setDraftMaxPositions(
      clampInt(bot.jev_max_positions ?? bot.max_positions, MIN_POSITIONS, MAX_POSITIONS, MAX_POSITIONS),
    );
    setDraftDailyLossPctInt(
      clampInt(
        bot.daily_loss_pct != null ? Math.round(bot.daily_loss_pct * 100) : undefined,
        MIN_DAILY_LOSS_PCT,
        MAX_DAILY_LOSS_PCT,
        DEFAULT_DAILY_LOSS_PCT,
      ),
    );
    setDraftCooldownHours(
      clampInt(bot.cooldown_hours, MIN_COOLDOWN_HOURS, MAX_COOLDOWN_HOURS, DEFAULT_COOLDOWN_HOURS),
    );
  }, [
    bot?.armed,
    bot?.allow_long,
    bot?.allow_short,
    bot?.order_source,
    bot?.auto_leverage,
    bot?.long_leverage,
    bot?.short_leverage,
    bot?.max_leverage,
    bot?.max_positions,
    bot?.jev_max_positions,
    bot?.daily_loss_pct,
    bot?.cooldown_hours,
  ]);

  const pill = statePillText(bot);
  const isTradingDisabled = Boolean(bot?.trading_disabled || bot?.venue === 'binance');
  const tradingDisabledReason = bot?.trading_disabled_reason?.trim() || TRADING_DISABLED_REASON;
  const editDisabled = busy || isTradingDisabled;
  const stopDisabled = busy || (isTradingDisabled && !bot?.armed);
  const hasSide = draftLong || draftShort;
  const needsJevKey = draftSource === 'jev' && !bot?.jev_key_configured;
  const canArm = Boolean(bot?.key_configured) && hasSide && !needsJevKey && !isTradingDisabled;
  const ticks = leverageTicks(maxLeverage);
  const longLevWarn = sideLeverageWarning('long', draftLongLev, safeLeverage.long);
  const shortLevWarn = sideLeverageWarning('short', draftShortLev, safeLeverage.short);
  const equity =
    totalEq != null && Number.isFinite(totalEq) && totalEq >= 0
      ? totalEq
      : availUsdt != null && Number.isFinite(availUsdt) && availUsdt >= 0
        ? availUsdt
        : null;

  function currentDraft(overrides: Partial<PendingSettings> = {}): PendingSettings {
    return {
      allowLong: draftLong,
      allowShort: draftShort,
      orderSource: draftSource,
      longLeverage: draftLongLev,
      shortLeverage: draftShortLev,
      maxPositions: draftMaxPositions,
      dailyLossPctInt: draftDailyLossPctInt,
      cooldownHours: draftCooldownHours,
      ...overrides,
    };
  }

  function resetDraftToSaved() {
    if (!bot) return;
    setDraftLong(bot.allow_long);
    setDraftShort(bot.allow_short);
    setDraftSource(savedSource);
    setDraftLongLev(savedLongLev);
    setDraftShortLev(savedShortLev);
    setDraftMaxPositions(savedMaxPositions);
    setDraftDailyLossPctInt(savedDailyLossPctInt);
    setDraftCooldownHours(savedCooldownHours);
  }

  function hasArmedDiff(next: PendingSettings): boolean {
    if (!bot) return false;
    return (
      next.allowLong !== bot.allow_long ||
      next.allowShort !== bot.allow_short ||
      next.orderSource !== savedSource ||
      next.longLeverage !== savedLongLev ||
      next.shortLeverage !== savedShortLev ||
      next.maxPositions !== savedMaxPositions ||
      next.dailyLossPctInt !== savedDailyLossPctInt ||
      next.cooldownHours !== savedCooldownHours
    );
  }

  function isRiskIncrease(next: PendingSettings): boolean {
    if (!bot?.armed) return false;
    const addingSide =
      (next.allowLong && !bot.allow_long) || (next.allowShort && !bot.allow_short);
    const changingSource = next.orderSource !== savedSource;
    return (
      addingSide ||
      changingSource ||
      next.longLeverage > savedLongLev ||
      next.shortLeverage > savedShortLev ||
      next.maxPositions > savedMaxPositions ||
      next.dailyLossPctInt > savedDailyLossPctInt ||
      next.cooldownHours < savedCooldownHours
    );
  }

  async function submitPut(enabled: boolean, next: PendingSettings, confirm?: string) {
    setBusy(true);
    setNotice(undefined);
    try {
      await authHttp.put(LIVE_AUTO_ENDPOINT, {
        enabled,
        allow_long: next.allowLong,
        allow_short: next.allowShort,
        order_source: next.orderSource,
        long_leverage: next.longLeverage,
        short_leverage: next.shortLeverage,
        jev_max_positions: next.maxPositions,
        daily_loss_pct: Number((next.dailyLossPctInt / 100).toFixed(2)),
        cooldown_hours: next.cooldownHours,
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

  function applyArmedChange(next: PendingSettings) {
    if (!bot?.armed || confirmModal || !hasArmedDiff(next)) return;
    if (isRiskIncrease(next)) {
      setConfirmInput('');
      setConfirmModal(next);
      return;
    }
    void submitPut(true, next);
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
    applyArmedChange(currentDraft({ allowLong: nextLong, allowShort: nextShort }));
  }

  function handleSourceChange(nextSource: AutoOrderSource) {
    if (nextSource === draftSource) return;
    if (!bot?.armed) {
      setDraftSource(nextSource);
      return;
    }
    applyArmedChange(currentDraft({ orderSource: nextSource }));
  }

  function handleMaxPositionsChange(raw: number, commitIfArmed: boolean) {
    const next = clampInt(raw, MIN_POSITIONS, MAX_POSITIONS, draftMaxPositions);
    setDraftMaxPositions(next);
    if (commitIfArmed && bot?.armed) {
      applyArmedChange(currentDraft({ maxPositions: next }));
    }
  }

  function handleDailyLossChange(raw: number, commitIfArmed: boolean) {
    const next = clampInt(raw, MIN_DAILY_LOSS_PCT, MAX_DAILY_LOSS_PCT, draftDailyLossPctInt);
    setDraftDailyLossPctInt(next);
    if (commitIfArmed && bot?.armed) {
      applyArmedChange(currentDraft({ dailyLossPctInt: next }));
    }
  }

  function handleCooldownChange(raw: number, commitIfArmed: boolean) {
    const next = clampInt(raw, MIN_COOLDOWN_HOURS, MAX_COOLDOWN_HOURS, draftCooldownHours);
    setDraftCooldownHours(next);
    if (commitIfArmed && bot?.armed) {
      applyArmedChange(currentDraft({ cooldownHours: next }));
    }
  }

  function openArmDialog() {
    if (isTradingDisabled) return;
    setConfirmInput('');
    setConfirmModal(currentDraft());
  }

  const positions = bot?.positions ?? [];
  const closed = bot?.closed_trades ?? [];

  return (
    <section className="sg-panel live-auto-card" aria-label="实盘自动下单">
      {isTradingDisabled ? (
        <div className="live-auto-banner is-disabled" role="note">
          OKX 账户 · 交易已停用：{tradingDisabledReason}
        </div>
      ) : (
        <div className="live-auto-banner" role="note">
          {BANNER_TEXT}
        </div>
      )}

      <div className="live-auto-head">
        <div className="live-auto-title-row">
          <h2>实盘自动下单</h2>
          {isTradingDisabled && <span className="live-auto-pill is-venue">OKX 账户</span>}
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
              disabled={stopDisabled}
              onClick={() => void handleStop()}
            >
              停止自动交易
            </button>
          </div>
        )}
      </div>

      <p className="live-auto-rules">
        {rulesText(
          draftMaxPositions,
          draftLongLev,
          draftShortLev,
          draftDailyLossPctInt,
          draftCooldownHours,
        )}
      </p>
      {equity != null && (
        <p className="live-auto-example">
          按当前权益 {usdtFormat.format(equity)} USDT：每仓保证金约{' '}
          {usdtFormat.format(equity / draftMaxPositions)} USDT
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
                disabled={editDisabled}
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
                disabled={editDisabled}
                onClick={() => handleSideToggle('short')}
              >
                做空：{draftShort ? '开' : '关'}
              </button>
            </div>

            <div className="live-auto-group" role="radiogroup" aria-label="实盘下单来源">
              <span className="live-auto-label">下单来源</span>
              <button
                type="button"
                role="radio"
                aria-checked={draftSource === 'jev'}
                className={`live-auto-btn${draftSource === 'jev' ? ' is-active' : ''}`}
                disabled={editDisabled}
                onClick={() => handleSourceChange('jev')}
              >
                Jev（默认）
              </button>
              <button
                type="button"
                role="radio"
                aria-checked={draftSource === 'rule_top2'}
                className={`live-auto-btn${draftSource === 'rule_top2' ? ' is-active' : ''}`}
                disabled={editDisabled}
                onClick={() => handleSourceChange('rule_top2')}
              >
                规则前 2
              </button>
            </div>
          </div>

          <div className="live-auto-lev-row">
            <div className="live-auto-group live-auto-lev-group">
              <div className="live-auto-lev-head">
                <label className="live-auto-label" htmlFor="live-auto-long-lev-slider">
                  做多杠杆
                </label>
                <span className={`live-auto-lev-badge is-long${longLevWarn ? ' is-warn' : ''}`}>
                  {draftLongLev}x
                </span>
                <span className="live-auto-lev-cap-note">安全 ≤ {safeLeverage.long}x</span>
              </div>
              <div className="live-auto-slider-wrap">
                <input
                  id="live-auto-long-lev-slider"
                  type="range"
                  className={`live-auto-slider${longLevWarn ? ' is-warn' : ''}`}
                  min={1}
                  max={maxLeverage}
                  step={1}
                  value={draftLongLev}
                  aria-label="做多杠杆"
                  aria-valuetext={`${draftLongLev} 倍`}
                  disabled={editDisabled}
                  onChange={e => setDraftLongLev(clampLeverage(Number(e.target.value), maxLeverage))}
                  onPointerUp={() => applyArmedChange(currentDraft())}
                  onMouseUp={() => applyArmedChange(currentDraft())}
                  onTouchEnd={() => applyArmedChange(currentDraft())}
                  onKeyDown={e => {
                    if (e.key === 'Enter') {
                      e.preventDefault();
                      applyArmedChange(currentDraft());
                    }
                  }}
                />
                <div className="live-auto-ticks" aria-hidden="true">
                  {ticks.map((tick, idx) => {
                    const ratio = maxLeverage > 1 ? ((tick - 1) / (maxLeverage - 1)) * 100 : 0;
                    const alignClass =
                      idx === 0 ? ' is-first' : idx === ticks.length - 1 ? ' is-last' : '';
                    return (
                      <span
                        key={tick}
                        className={`live-auto-tick${alignClass}${draftLongLev === tick ? ' is-active' : ''}`}
                        style={{ left: `${ratio}%` }}
                      >
                        {tick}
                      </span>
                    );
                  })}
                </div>
              </div>
              {longLevWarn && (
                <p className="live-auto-lev-warn" role="alert">
                  {longLevWarn}
                </p>
              )}
            </div>

            <div className="live-auto-group live-auto-lev-group">
              <div className="live-auto-lev-head">
                <label className="live-auto-label" htmlFor="live-auto-short-lev-slider">
                  做空杠杆
                </label>
                <span className={`live-auto-lev-badge is-short${shortLevWarn ? ' is-warn' : ''}`}>
                  {draftShortLev}x
                </span>
                <span className="live-auto-lev-cap-note">安全 ≤ {safeLeverage.short}x</span>
              </div>
              <div className="live-auto-slider-wrap">
                <input
                  id="live-auto-short-lev-slider"
                  type="range"
                  className={`live-auto-slider${shortLevWarn ? ' is-warn' : ''}`}
                  min={1}
                  max={maxLeverage}
                  step={1}
                  value={draftShortLev}
                  aria-label="做空杠杆"
                  aria-valuetext={`${draftShortLev} 倍`}
                  disabled={editDisabled}
                  onChange={e =>
                    setDraftShortLev(clampLeverage(Number(e.target.value), maxLeverage))
                  }
                  onPointerUp={() => applyArmedChange(currentDraft())}
                  onMouseUp={() => applyArmedChange(currentDraft())}
                  onTouchEnd={() => applyArmedChange(currentDraft())}
                  onKeyDown={e => {
                    if (e.key === 'Enter') {
                      e.preventDefault();
                      applyArmedChange(currentDraft());
                    }
                  }}
                />
                <div className="live-auto-ticks" aria-hidden="true">
                  {ticks.map((tick, idx) => {
                    const ratio = maxLeverage > 1 ? ((tick - 1) / (maxLeverage - 1)) * 100 : 0;
                    const alignClass =
                      idx === 0 ? ' is-first' : idx === ticks.length - 1 ? ' is-last' : '';
                    return (
                      <span
                        key={tick}
                        className={`live-auto-tick${alignClass}${draftShortLev === tick ? ' is-active' : ''}`}
                        style={{ left: `${ratio}%` }}
                      >
                        {tick}
                      </span>
                    );
                  })}
                </div>
              </div>
              {shortLevWarn && (
                <p className="live-auto-lev-warn" role="alert">
                  {shortLevWarn}
                </p>
              )}
            </div>
          </div>

          <p className="live-auto-lev-cap-note">{OKX_CAP_NOTE}</p>

          <div className="live-auto-steppers" aria-label="风控参数">
            <div className="live-auto-stepper">
              <label className="live-auto-label" htmlFor="live-auto-max-pos">
                最多持仓
              </label>
              <div className="live-auto-stepper-box">
                <button
                  type="button"
                  className="live-auto-step-btn"
                  aria-label="减少最多持仓"
                  disabled={editDisabled || draftMaxPositions <= MIN_POSITIONS}
                  onClick={() => handleMaxPositionsChange(draftMaxPositions - 1, true)}
                >
                  −
                </button>
                <input
                  id="live-auto-max-pos"
                  type="number"
                  className="live-auto-step-input"
                  aria-label="最多持仓"
                  min={MIN_POSITIONS}
                  max={MAX_POSITIONS}
                  step={1}
                  value={draftMaxPositions}
                  disabled={editDisabled}
                  onChange={e => handleMaxPositionsChange(Number(e.target.value), false)}
                  onBlur={() => applyArmedChange(currentDraft())}
                  onKeyDown={e => {
                    if (e.key === 'Enter') {
                      e.preventDefault();
                      applyArmedChange(currentDraft());
                    }
                  }}
                />
                <span className="live-auto-step-unit">仓</span>
                <button
                  type="button"
                  className="live-auto-step-btn"
                  aria-label="增加最多持仓"
                  disabled={editDisabled || draftMaxPositions >= MAX_POSITIONS}
                  onClick={() => handleMaxPositionsChange(draftMaxPositions + 1, true)}
                >
                  +
                </button>
              </div>
            </div>

            <div className="live-auto-stepper">
              <label className="live-auto-label" htmlFor="live-auto-daily-loss">
                日亏停机
              </label>
              <div className="live-auto-stepper-box">
                <button
                  type="button"
                  className="live-auto-step-btn"
                  aria-label="减少日亏停机"
                  disabled={editDisabled || draftDailyLossPctInt <= MIN_DAILY_LOSS_PCT}
                  onClick={() => handleDailyLossChange(draftDailyLossPctInt - 1, true)}
                >
                  −
                </button>
                <input
                  id="live-auto-daily-loss"
                  type="number"
                  className="live-auto-step-input"
                  aria-label="日亏停机"
                  min={MIN_DAILY_LOSS_PCT}
                  max={MAX_DAILY_LOSS_PCT}
                  step={1}
                  value={draftDailyLossPctInt}
                  disabled={editDisabled}
                  onChange={e => handleDailyLossChange(Number(e.target.value), false)}
                  onBlur={() => applyArmedChange(currentDraft())}
                  onKeyDown={e => {
                    if (e.key === 'Enter') {
                      e.preventDefault();
                      applyArmedChange(currentDraft());
                    }
                  }}
                />
                <span className="live-auto-step-unit">%</span>
                <button
                  type="button"
                  className="live-auto-step-btn"
                  aria-label="增加日亏停机"
                  disabled={editDisabled || draftDailyLossPctInt >= MAX_DAILY_LOSS_PCT}
                  onClick={() => handleDailyLossChange(draftDailyLossPctInt + 1, true)}
                >
                  +
                </button>
              </div>
            </div>

            <div className="live-auto-stepper">
              <label className="live-auto-label" htmlFor="live-auto-cooldown">
                冷却
              </label>
              <div className="live-auto-stepper-box">
                <button
                  type="button"
                  className="live-auto-step-btn"
                  aria-label="减少冷却"
                  disabled={editDisabled || draftCooldownHours <= MIN_COOLDOWN_HOURS}
                  onClick={() => handleCooldownChange(draftCooldownHours - 1, true)}
                >
                  −
                </button>
                <input
                  id="live-auto-cooldown"
                  type="number"
                  className="live-auto-step-input is-wide"
                  aria-label="冷却"
                  min={MIN_COOLDOWN_HOURS}
                  max={MAX_COOLDOWN_HOURS}
                  step={1}
                  value={draftCooldownHours}
                  disabled={editDisabled}
                  onChange={e => handleCooldownChange(Number(e.target.value), false)}
                  onBlur={() => applyArmedChange(currentDraft())}
                  onKeyDown={e => {
                    if (e.key === 'Enter') {
                      e.preventDefault();
                      applyArmedChange(currentDraft());
                    }
                  }}
                />
                <span className="live-auto-step-unit">h</span>
                <button
                  type="button"
                  className="live-auto-step-btn"
                  aria-label="增加冷却"
                  disabled={editDisabled || draftCooldownHours >= MAX_COOLDOWN_HOURS}
                  onClick={() => handleCooldownChange(draftCooldownHours + 1, true)}
                >
                  +
                </button>
              </div>
            </div>
          </div>

          <div className="live-auto-meta">
            <span>
              当前自动持仓 {bot.open_count}/{savedMaxPositions}
            </span>
            <span>今日已实现 {formatUsdtSigned(bot.today_realized)}</span>
            <span>
              自动浮盈亏 {bot.unrealized_pnl == null ? '—' : formatUsdtSigned(bot.unrealized_pnl)}
            </span>
            {isTradingDisabled ? (
              <span className="live-auto-warn">{tradingDisabledReason}</span>
            ) : (
              <>
                {!bot.key_configured && <span className="live-auto-warn">需先配置实盘 OKX 密钥</span>}
                {!hasSide && !bot.armed && (
                  <span className="live-auto-warn">请至少开启做多或做空方向后再启动</span>
                )}
                {needsJevKey && (
                  <span className="live-auto-warn">未配置 Jev Key，无法以 Jev 来源开启</span>
                )}
              </>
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
              {' · '}每仓 = 总权益 ÷ {confirmModal.maxPositions}（余额不足按可用） · 做多{' '}
              {confirmModal.longLeverage} 倍 / 做空 {confirmModal.shortLeverage} 倍逐仓 · 日亏{' '}
              {confirmModal.dailyLossPctInt}% · 冷却 {confirmModal.cooldownHours}h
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
                  if (bot?.armed) resetDraftToSaved();
                }}
              >
                取消
              </button>
              <button
                type="button"
                className="sg-button live-auto-arm-btn"
                disabled={busy || confirmInput.trim() !== LIVE_ARM_CONFIRM_PHRASE}
                onClick={() => void submitPut(true, confirmModal, confirmInput.trim())}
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
