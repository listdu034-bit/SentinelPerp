import { useRef, useState } from 'react';
import { Popconfirm } from 'antd';
import { useQueryClient } from '@tanstack/react-query';
import { errorMessage } from '../api';
import { authHttp } from '../auth';
import { botParams, botPausedMessage, botPath, botQuery, signedAmount, useBotStatus } from '../signal/trading';

export default function DemoBotSettings({ configured }: { configured: boolean }) {
  const status = useBotStatus();
  const data = status.data;
  const client = useQueryClient();
  const form = useRef<HTMLFormElement>(null);
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState('');

  async function save(enabled: boolean, action: 'toggle' | 'parameters' | 'stop') {
    if (!data || (action === 'parameters' && !form.current?.reportValidity())) return;
    setBusy(true);
    setError('');
    try {
      if (action === 'stop') {
        await authHttp.post(`${botPath}/stop`, null, { params: botParams });
      } else {
        const fields = action === 'parameters' ? new FormData(form.current!) : null;
        await authHttp.put(botPath, {
          enabled,
          pct: fields ? Number(fields.get('pct')) / 100 : data.pct,
          max_positions: fields ? Number(fields.get('max_positions')) : data.max_positions,
          daily_loss_pct: fields ? Number(fields.get('daily_loss_pct')) / 100 : data.daily_loss_pct,
        }, { params: botParams });
      }
      await client.invalidateQueries({ queryKey: botQuery });
    } catch (cause) {
      setError(errorMessage(cause));
    } finally {
      setBusy(false);
    }
  }

  return <section className="exchange-bot" aria-label="自动交易">
    <h5>自动交易</h5>
    {status.isPending && <p role="status">正在读取自动交易设置…</p>}
    {(error || status.error) && <p className="sg-inline-error" role="alert">{error || errorMessage(status.error)}</p>}
    {data?.paused && <p>{botPausedMessage}</p>}
    {data && <>
      <form className="exchange-key-form" ref={form} onSubmit={event => {
        event.preventDefault();
        void save(data.enabled, 'parameters');
      }}>
        <div className="exchange-bot-fields" key={`${data.pct}:${data.max_positions}:${data.daily_loss_pct}`}>
          <label>每笔占可用 USDT %
            <input name="pct" type="number" min="0" max="25" step="any" defaultValue={data.pct * 100} required />
          </label>
          <label>最多持仓
            <input name="max_positions" type="number" min="1" max="10" defaultValue={data.max_positions} required />
          </label>
          <label>每日止损 %
            <input name="daily_loss_pct" type="number" min="0" max="20" step="any" defaultValue={data.daily_loss_pct * 100} required />
          </label>
        </div>
        <div className="exchange-bot-actions">
          <Popconfirm title="将按已启用的共识条件在模拟盘自动下单"
            okText="确认开启" cancelText="取消" onConfirm={() => save(true, 'toggle')} disabled={data.paused || data.enabled || busy || !configured}>
            <button className="sg-button" type="button" role="switch" aria-label="自动交易"
              aria-checked={data.enabled && !data.paused} disabled={data.paused || busy || (!configured && !data.enabled)}
              onClick={() => { if (data.enabled) void save(false, 'toggle'); }}>
              {data.paused ? '已暂停' : data.enabled ? '已开启' : '已关闭'}
            </button>
          </Popconfirm>
          <button className="sg-button" type="submit" disabled={data.paused || busy}>保存参数</button>
          <button className="sg-button exchange-bot-stop" type="button" disabled={busy}
            onClick={() => void save(false, 'stop')}>全部停止</button>
        </div>
      </form>
      <p className="sg-muted exchange-bot-status">
        <span>上次运行时间 {data.last_run ? new Date(data.last_run).toLocaleString('zh-CN', { hour12: false }) : '—'}</span>
        <span>当前持仓 {data.open_count}/{data.max_positions}</span>
        <span>今日盈亏 {signedAmount(data.today_pnl)} USDT</span>
        {data.stopped_reason && <span>{data.stopped_reason === 'daily_stop' ? '当日止损' : '手动停止'}</span>}
      </p>
      {data.non_bot_positions === null
        ? <p className="sg-muted">暂时无法读取非自动仓位</p>
        : !!data.non_bot_positions.length && <p className="exchange-ip-warning">
          非自动仓位 · {data.non_bot_positions.map(position => position.inst_id).join('、')}
        </p>}
    </>}
  </section>;
}
