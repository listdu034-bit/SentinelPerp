import { useEffect, useRef, useState, type FormEvent } from 'react';
import { Popconfirm } from 'antd';
import { useQuery, useQueryClient } from '@tanstack/react-query';
import { errorMessage } from '../api';
import { authHttp } from '../auth';
import { OKX_ACCOUNT_QUERY, OKX_ENDPOINT, type OkxKeyStatus } from '../signal/okx';
import '../signal/signal.css';
import '../signal/okxSettings.css';

type KeySlots = { demo: OkxKeyStatus; live: OkxKeyStatus };
const keyQuery = ['okx', 'keys'] as const;
const demoEndpoint = `${OKX_ENDPOINT}/keys/demo`;
const fields = [['api_key', 'API Key'], ['secret_key', 'Secret Key'], ['passphrase', 'Passphrase']] as const;
const emptyStatus: OkxKeyStatus = {
  configured: false, masked_api_key: null, perm: null, ip_bound: null, label: null, saved_at: null,
};

export default function OkxSettings() {
  const section = useRef<HTMLElement>(null);
  const client = useQueryClient();
  const [busy, setBusy] = useState<'save' | 'delete'>();
  const [notice, setNotice] = useState('');
  const keys = useQuery({
    queryKey: keyQuery,
    queryFn: async ({ signal }) => (await authHttp.get<KeySlots>(`${OKX_ENDPOINT}/keys`, { signal })).data,
    refetchInterval: false,
    refetchOnWindowFocus: false,
    retry: false,
  });
  const demo = keys.data?.demo;

  useEffect(() => {
    if (window.location.hash === '#okx-exchange') section.current?.scrollIntoView?.();
  }, []);

  async function updateKeys(action: 'save' | 'delete', values?: Record<string, string>) {
    setBusy(action);
    setNotice('');
    try {
      let status = emptyStatus;
      if (action === 'save') {
        status = (await authHttp.put<OkxKeyStatus>(demoEndpoint, values)).data;
      } else {
        await authHttp.delete(demoEndpoint);
      }
      await client.cancelQueries({ queryKey: keyQuery });
      client.setQueryData<KeySlots>(keyQuery, previous => ({ demo: status, live: previous?.live ?? emptyStatus }));
      client.removeQueries({ queryKey: OKX_ACCOUNT_QUERY });
    } catch (error) {
      setNotice(errorMessage(error));
    } finally {
      setBusy(undefined);
    }
  }

  function save(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    const form = new FormData(event.currentTarget);
    const values = Object.fromEntries(fields.map(([name]) => [name, String(form.get(name) ?? '').trim()]));
    if (Object.values(values).some(value => !value)) {
      setNotice('请填写 API Key、Secret Key 和 Passphrase。');
      return;
    }
    void updateKeys('save', values);
  }

  const permissions = demo?.perm?.toLowerCase().split(',').map(value => value.trim()) ?? [];
  return <section id="okx-exchange" className="sg okx-settings" ref={section} aria-labelledby="okx-settings-title">
    <h2 id="okx-settings-title">OKX 交易所</h2>
    <div className="okx-settings-grid">
      <section className="sg-panel okx-key-card" aria-label="模拟盘">
        <header><h3>模拟盘</h3>{demo && <span className="sg-tag">{demo.configured ? '已配置' : '未配置'}</span>}</header>
        {(notice || keys.error) && <div className="sg-inline-error" role="alert">{notice || errorMessage(keys.error)}</div>}
        {keys.isPending && <p className="sg-muted" role="status">正在读取密钥状态…</p>}
        {!demo && keys.isError && <button className="sg-button" onClick={() => void keys.refetch()}>重试</button>}
        {demo?.configured && <>
          <dl className="okx-key-details">
            <dt>API Key</dt><dd className="sg-number">{demo.masked_api_key}</dd>
            <dt>权限</dt><dd className="okx-permissions">
              {permissions.includes('read') && <span className="sg-tag">读取</span>}
              {permissions.includes('trade') && <span className="sg-tag">交易</span>}
              {!permissions.includes('read') && !permissions.includes('trade') && '—'}
            </dd>
            <dt>IP 绑定</dt><dd>{demo.ip_bound ? '已绑定' : <span className="okx-ip-warning">⚠ 未绑定 IP，建议在 OKX 绑定 162.35.36.135</span>}</dd>
            <dt>保存时间</dt><dd>{demo.saved_at ? <time dateTime={demo.saved_at}>{new Date(demo.saved_at).toLocaleString('zh-CN', { hour12: false })}</time> : '—'}</dd>
          </dl>
          <Popconfirm title="删除模拟盘密钥？" okText="确认删除" cancelText="取消" onConfirm={() => updateKeys('delete')} disabled={!!busy}>
            <button className="sg-button" type="button" disabled={!!busy}>{busy === 'delete' ? '删除中…' : '删除'}</button>
          </Popconfirm>
        </>}
        {demo && !demo.configured && <form onSubmit={save} autoComplete="off" className="okx-key-form">
          <p className="sg-muted">只勾选"读取"和"交易"，不要勾选"提现"；绑定 IP 162.35.36.135</p>
          {fields.map(([name, label]) => <label key={name}>
            {label}<input type="password" name={name} autoComplete="off" required maxLength={128} disabled={!!busy} />
          </label>)}
          <button className="sg-button okx-save-button" type="submit" disabled={!!busy}>{busy === 'save' ? '验证中…' : '验证并保存'}</button>
        </form>}
      </section>
      <section className="sg-panel okx-key-card" aria-label="实盘" aria-disabled="true">
        <header><h3>实盘</h3></header>
        <p className="sg-muted">后续步骤开放</p>
      </section>
    </div>
  </section>;
}
