import { useEffect, useRef, useState, type FormEvent } from 'react';
import { Popconfirm } from 'antd';
import { useQueryClient } from '@tanstack/react-query';
import { errorMessage } from '../api';
import { authHttp } from '../auth';
import {
  EXCHANGES_QUERY, envLabel, exchangeAccountQuery, exchangeContractsQuery, exchangePath, useExchanges,
  type ExchangeConnection, type ExchangeKeyStatus,
} from '../signal/exchanges';
import '../signal/signal.css';
import '../signal/exchangeSettings.css';

const emptyStatus: ExchangeKeyStatus = {
  configured: false, masked_api_key: null, perm: null, ip_bound: null, label: null, saved_at: null,
};

function KeySlot({ exchange, env }: { exchange: ExchangeConnection; env: string }) {
  const client = useQueryClient();
  const [busy, setBusy] = useState<'save' | 'delete'>();
  const [notice, setNotice] = useState('');
  const status = exchange.status[env];
  const label = envLabel(env);
  const live = env === 'live';
  const endpoint = `${exchangePath(exchange.id)}/keys/${encodeURIComponent(env)}`;

  async function updateKeys(action: 'save' | 'delete', values?: Record<string, string>) {
    setBusy(action);
    setNotice('');
    try {
      let status = emptyStatus;
      if (action === 'save') {
        status = (await authHttp.put<ExchangeKeyStatus>(endpoint, values)).data;
      } else {
        await authHttp.delete(endpoint);
      }
      await client.cancelQueries({ queryKey: EXCHANGES_QUERY });
      client.setQueryData<ExchangeConnection[]>(EXCHANGES_QUERY, previous => previous?.map(connection =>
        connection.id === exchange.id
          ? { ...connection, status: { ...connection.status, [env]: status } }
          : connection
      ));
      client.removeQueries({ queryKey: exchangeAccountQuery(exchange.id, env), exact: true });
      client.removeQueries({ queryKey: exchangeContractsQuery(exchange.id, env), exact: true });
      if (exchange.id === 'binance') {
        await client.invalidateQueries({ queryKey: ['desk-balance'] });
      }
    } catch (error) {
      setNotice(errorMessage(error));
    } finally {
      setBusy(undefined);
    }
  }

  function save(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    const form = new FormData(event.currentTarget);
    const values = Object.fromEntries(exchange.fields.map(({ id }) => [id, String(form.get(id) ?? '').trim()]));
    if (Object.values(values).some(value => !value)) {
      setNotice('请填写所有密钥字段。');
      return;
    }
    void updateKeys('save', values);
  }

  const isBinance = exchange.id === 'binance';
  const permissions = status.perm?.toLowerCase().split(',').map(value => value.trim()) ?? [];
  const canRead = permissions.includes('read') || permissions.includes('read_only');
  const canTrade = permissions.includes('trade');
  return <section className="sg-panel exchange-key-card" aria-label={label}>
    <header><h4>{label}</h4><span className="sg-tag">{status.configured ? '已配置' : '未配置'}</span></header>
    {live && !isBinance && <p className="sg-muted exchange-live-note">实盘自动交易需要在账户页确认开启</p>}
    {live && isBinance && <p className="sg-muted exchange-live-note">请使用只读 API 密钥（不要开启交易和提现权限）</p>}
    {notice && <div className="sg-inline-error" role="alert">{notice}</div>}
    {status.configured ? <>
      <dl className="exchange-key-details">
        <dt>{exchange.fields[0]?.label}</dt><dd className="sg-number">{status.masked_api_key}</dd>
        <dt>权限</dt><dd className="exchange-permissions">
          {canRead && <span className="sg-tag">读取</span>}
          {canTrade && <span className="sg-tag">交易</span>}
          {live && canTrade && <small className="sg-muted">交易权限仅用于已开启的实盘自动下单</small>}
          {isBinance && !canTrade && <small className="sg-muted">仅用于只读余额快照</small>}
          {!canRead && !canTrade && '—'}
        </dd>
        {!isBinance && <>
          <dt>IP 绑定</dt><dd>{status.ip_bound ? '已绑定' : <span className="exchange-ip-warning">⚠ 未绑定 IP，建议在 {exchange.name} 绑定服务器出口 IP</span>}</dd>
        </>}
        <dt>保存时间</dt><dd>{status.saved_at ? <time dateTime={status.saved_at}>{new Date(status.saved_at).toLocaleString('zh-CN', { hour12: false })}</time> : '—'}</dd>
      </dl>
      <Popconfirm title={`删除${label}密钥？`} okText="确认删除" cancelText="取消" onConfirm={() => updateKeys('delete')} disabled={!!busy}>
        <button className="sg-button" type="button" disabled={!!busy}>{busy === 'delete' ? '删除中…' : '删除'}</button>
      </Popconfirm>
    </> : <form onSubmit={save} autoComplete="off" className="exchange-key-form">
      <p className="sg-muted">
        {isBinance
          ? '请使用只读 API 密钥（不要开启交易和提现权限）'
          : '查看账户只需勾选"读取"；自动下单另需"交易"；不要勾选"提现"；必须绑定服务器出口 IP'}
      </p>
      {exchange.fields.map(field => <label key={field.id}>
        {field.label}<input type="password" name={field.id} autoComplete="off" required maxLength={128} disabled={!!busy} />
      </label>)}
      <button className="sg-button exchange-save-button" type="submit" disabled={!!busy}>{busy === 'save' ? '验证中…' : '验证并保存'}</button>
    </form>}
  </section>;
}

export default function ExchangeSettings() {
  const section = useRef<HTMLElement>(null);
  const exchanges = useExchanges();

  useEffect(() => {
    if (window.location.hash === '#exchanges') section.current?.scrollIntoView?.();
  }, []);

  return <section id="exchanges" className="sg exchange-settings" ref={section} aria-labelledby="exchange-settings-title">
    <h2 id="exchange-settings-title">交易所</h2>
    {exchanges.isPending && <p className="sg-muted" role="status">正在读取交易所…</p>}
    {exchanges.error && <div className="sg-inline-error" role="alert">
      <p>{errorMessage(exchanges.error)}</p>
      <button className="sg-button" onClick={() => void exchanges.refetch()}>重试</button>
    </div>}
    <div className="exchange-list">
      {exchanges.data?.map(exchange => <section
        key={exchange.id}
        className={exchange.supported ? 'sg-panel exchange-card' : 'sg-panel exchange-card exchange-unsupported'}
        aria-label={exchange.name}
      >
        <h3>{exchange.name}</h3>
        {exchange.supported ? (
          <div className="exchange-slots">
            {exchange.envs.filter(env => env === 'live').map(env => <KeySlot key={env} exchange={exchange} env={env} />)}
          </div>
        ) : <span className="sg-tag">暂未支持</span>}
      </section>)}
    </div>
  </section>;
}
