import { useState } from 'react';
import { useQueryClient } from '@tanstack/react-query';
import { errorMessage } from '../api';
import { authHttp } from '../auth';
import type { DemoOrderSource } from '../types';
import { formatUsdtSigned, JEV_BOT_QUERY_KEY, useJevBotStatus } from '../pages/slotsData';

const JEV_BOT_ENDPOINT = '/api/exchanges/okx/bot/jev';
const DEFAULT_BANNER = '模拟盘联调（策略未验证）';
const DEFAULT_EXITS_NOTE =
  '多：止损 −10% + 见顶离场 + 48h；空：止损 min(参考高点, +20%) + 48h；无止盈';

export default function DemoBotCard() {
  const queryClient = useQueryClient();
  const botQuery = useJevBotStatus();
  const bot = botQuery.data;
  const [busy, setBusy] = useState(false);
  const [notice, setNotice] = useState<{ kind: 'ok' | 'err'; text: string }>();

  const orderSource: DemoOrderSource = bot?.order_source === 'rule_top2' ? 'rule_top2' : 'jev';
  const banner = bot?.label || DEFAULT_BANNER;
  const exitsNote = bot?.exits_note || DEFAULT_EXITS_NOTE;
  const needsJevKey = orderSource === 'jev' && !bot?.key_configured;
  const canEnable = Boolean(bot?.demo_key_configured) && !needsJevKey;

  async function save(nextEnabled: boolean, nextSource: DemoOrderSource) {
    if (!bot) return;
    setBusy(true);
    setNotice(undefined);
    try {
      await authHttp.put(
        JEV_BOT_ENDPOINT,
        {
          enabled: nextEnabled,
          order_source: nextSource,
          pct: bot.pct,
          max_positions: Math.min(2, bot.max_positions || 2),
          daily_loss_pct: bot.daily_loss_pct,
        },
        { params: { env: 'demo' } },
      );
      await queryClient.invalidateQueries({ queryKey: JEV_BOT_QUERY_KEY });
      const srcLabel = nextSource === 'jev' ? 'Jev（默认）' : '规则前 2';
      setNotice({
        kind: 'ok',
        text: `已保存：${nextEnabled ? '已开启' : '已关闭'} · 下单来源 ${srcLabel}`,
      });
    } catch (cause) {
      setNotice({ kind: 'err', text: errorMessage(cause) });
    } finally {
      setBusy(false);
    }
  }

  return (
    <section className="sg-panel demo-bot-card" aria-label="模拟盘自动下单">
      <div className="demo-bot-head">
        <div className="demo-bot-title-row">
          <h2>模拟盘自动下单</h2>
          <span className="demo-bot-banner">{banner}</span>
        </div>
        {bot && (
          <button
            type="button"
            className={`sg-button demo-bot-switch${bot.enabled ? ' is-on' : ''}`}
            role="switch"
            aria-label="模拟自动下单"
            aria-checked={bot.enabled}
            disabled={busy || (!bot.enabled && !canEnable)}
            onClick={() => void save(!bot.enabled, orderSource)}
          >
            {bot.enabled ? '已开启' : '已关闭'}
          </button>
        )}
      </div>

      <p className="demo-bot-exits">{exitsNote}</p>

      {botQuery.isError ? (
        <p className="demo-bot-muted" role="status">
          模拟盘自动下单状态暂不可用
        </p>
      ) : !bot ? (
        <p className="demo-bot-muted" role="status">
          正在读取模拟盘自动下单设置…
        </p>
      ) : (
        <div className="demo-bot-body">
          <div className="demo-bot-control-row">
            <span className="demo-bot-label">下单来源</span>
            <div className="demo-bot-source-group" role="radiogroup" aria-label="下单来源">
              <button
                type="button"
                role="radio"
                aria-checked={orderSource === 'jev'}
                className={`demo-bot-source-btn${orderSource === 'jev' ? ' is-active' : ''}`}
                disabled={busy}
                onClick={() => {
                  if (orderSource !== 'jev') void save(bot.enabled, 'jev');
                }}
              >
                Jev（默认）
              </button>
              <button
                type="button"
                role="radio"
                aria-checked={orderSource === 'rule_top2'}
                className={`demo-bot-source-btn${orderSource === 'rule_top2' ? ' is-active' : ''}`}
                disabled={busy}
                onClick={() => {
                  if (orderSource !== 'rule_top2') void save(bot.enabled, 'rule_top2');
                }}
              >
                规则前 2
              </button>
            </div>
          </div>

          <div className="demo-bot-meta">
            <span>最多 {bot.max_positions} 仓 · 单笔 {Math.round(bot.pct * 100)}% · 日停 {Math.round(bot.daily_loss_pct * 100)}%</span>
            <span>当前持仓 {bot.open_count}/{bot.max_positions}</span>
            <span>今日模拟盈亏 {formatUsdtSigned(bot.today_pnl)}</span>
            {needsJevKey && <span className="demo-bot-warn">未配置 Jev Key，无法以 Jev 来源开启</span>}
            {!bot.demo_key_configured && <span className="demo-bot-warn">需先配置 OKX 模拟盘密钥</span>}
          </div>

          {notice && (
            <p
              className={notice.kind === 'err' ? 'demo-bot-warn' : 'demo-bot-ok'}
              role="status"
            >
              {notice.text}
            </p>
          )}
        </div>
      )}
    </section>
  );
}
