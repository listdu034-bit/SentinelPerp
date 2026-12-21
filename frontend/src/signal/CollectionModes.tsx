import { useState } from 'react';
import { useQuery } from '@tanstack/react-query';
import * as Dialog from '@radix-ui/react-dialog';
import { http, errorMessage } from '../api';
import { resolveMarket } from './marketData';
import './collectionModes.css';

export type CollectionMode = 'reference' | 'candles_only';
export interface ModeInterval {
  symbol: string;
  mode: CollectionMode;
  valid_from: string;
  valid_to: string | null;
  note: string | null;
}
export interface ModeSnapshot {
  time: string;
  reference_symbols: string[];
  candles_only_symbols: string[];
  current?: ModeInterval[];
  history: ModeInterval[];
}

export const useCollectionModes = () =>
  useQuery({
    queryKey: ['collection-modes'],
    queryFn: async ({ signal }) =>
      (await http.get<ModeSnapshot>('/collection/modes', { signal })).data,
    refetchInterval: false,
    refetchOnMount: 'always',
    refetchOnWindowFocus: false,
    refetchOnReconnect: false,
    retry: false,
  });

export function ReferenceNote() {
  const { data } = useCollectionModes();
  return data?.reference_symbols.length ? (
    <p className="sg-muted cm-note">
      {data.reference_symbols.map(s => s.replace('-USDT-SWAP', '')).join('、')} 为参考币，不参与排名
    </p>
  ) : null;
}

const utc = (time: string) => new Date(time).toISOString().slice(11, 16);
const since = (time: string) =>
  new Date(time).toISOString().slice(5, 16).replace('T', ' ') + ' UTC 起';
const modeLabel = (mode?: string) => (mode === 'candles_only' ? '仅 K 线' : '参考模式');
const pendingPhrase = (row: ModeInterval) =>
  row.valid_to
    ? row.mode === 'candles_only'
      ? '结束仅 K 线'
      : '恢复采集成交'
    : `切换${modeLabel(row.mode)}`;

export function CollectionModes({ embedded = false }: { embedded?: boolean }) {
  const query = useCollectionModes();
  const [symbol, setSymbol] = useState('');
  const [pending, setPending] = useState<{
    symbol: string;
    mode: 'full' | CollectionMode;
    from?: CollectionMode;
  }>();
  const [saving, setSaving] = useState(false);
  const [message, setMessage] = useState('');
  const [error, setError] = useState('');

  const choose = (value: string, mode: 'full' | CollectionMode, from?: CollectionMode) => {
    const resolved = resolveMarket(value);
    if (!resolved) {
      setError('请输入有效的 USDT 永续合约');
      return;
    }
    setError('');
    setPending({ symbol: resolved, mode, from });
  };

  const effective = new Date(Math.floor(Date.now() / 60000) * 60000 + 180000).toISOString();
  const save = async () => {
    if (!pending) return;
    setSaving(true);
    setError('');
    try {
      const result = await http.put<{ effective_minute: string }>(
        '/collection/modes/' + encodeURIComponent(pending.symbol),
        { mode: pending.mode },
      );
      setMessage(pending.symbol + ' 将于 ' + utc(result.data.effective_minute) + ' UTC 生效');
      setPending(undefined);
      setSymbol('');
      await query.refetch();
    } catch (e) {
      setError(errorMessage(e));
    } finally {
      setSaving(false);
    }
  };

  const modes = query.data;
  const pendingRows = (modes?.history ?? []).filter(
    row =>
      Date.parse(row.valid_from) > Date.now() ||
      (row.valid_to && Date.parse(row.valid_to) > Date.now()),
  );
  const description =
    pending?.mode === 'candles_only'
      ? `将只保留 ${pending.symbol} 的 1 分钟 K 线，预计自 ${utc(effective)} UTC 起持仓、资金费率、清算、基差、多空比和盘口为“未采集”。`
      : pending?.mode === 'reference'
        ? `将停止采集 ${pending.symbol} 的逐笔成交，预计自 ${utc(effective)} UTC 起成交相关特征为“未采集”，期间的成交之后无法补回`
        : pending?.from === 'candles_only'
          ? `将恢复 ${pending.symbol} 的全部数据采集，预计自 ${utc(effective)} UTC 起生效，停采期间的数据仍为空。`
          : `将恢复采集 ${pending?.symbol} 的逐笔成交，预计自 ${utc(effective)} UTC 起生效，首个分钟可能需要修复；当天 CVD 仍为空。`;
  const footnote =
    pending?.mode === 'candles_only'
      ? '准确生效分钟以提交后的服务端回执为准。未采集的来源不计为缺失。'
      : pending?.mode === 'full' && pending.from === 'candles_only'
        ? '准确生效分钟以提交后的服务端回执为准。'
        : '准确生效分钟以提交后的服务端回执为准。其他数据源保持采集。';

  return (
    <section
      className={embedded ? 'cm-panel cm-embedded' : 'sg-panel cm-panel'}
      aria-label="采集范围"
    >
      {!embedded && <h2>采集范围</h2>}
      <p className="sg-muted">
        “仅 K 线”的币只保留 1 分钟 K 线，其他数据暂停采集，停采期间的数据补不回来；“参考模式”只停 OKX 逐笔成交。对 OKX 和币安同时生效。
      </p>
      {query.isPending ? (
        <p role="status">加载采集范围…</p>
      ) : query.isError ? (
        <p role="alert">
          采集范围暂不可用{' '}
          <button className="sg-button" type="button" onClick={() => void query.refetch()}>
            重试
          </button>
        </p>
      ) : (
        <>
          {!modes?.reference_symbols.length && (
            <p className="sg-muted">暂无参考币，所有合约均采集成交</p>
          )}
          <ul>
            {modes &&
              modes.reference_symbols.map(name => {
                const interval = (modes.current ?? modes.history).find(
                  row =>
                    row.symbol === name &&
                    Date.parse(row.valid_from) <= Date.now() &&
                    (!row.valid_to || Date.parse(row.valid_to) > Date.now()),
                );
                const candles = interval?.mode === 'candles_only';
                return (
                  <li key={name}>
                    <span className="cm-symbol">
                      {name}
                      <small>{interval ? since(interval.valid_from) : '历史见接口'}</small>
                    </span>
                    <div className="cm-mode-actions">
                      <span className="cm-mode-tag">{modeLabel(interval?.mode)}</span>
                      {candles ? (
                        <button
                          className="sg-button"
                          type="button"
                          aria-label={'改为参考模式 ' + name}
                          onClick={() => choose(name, 'reference')}
                        >
                          改为参考模式
                        </button>
                      ) : (
                        <button
                          className="sg-button"
                          type="button"
                          aria-label={'改为仅 K 线 ' + name}
                          onClick={() => choose(name, 'candles_only')}
                        >
                          改为仅 K 线
                        </button>
                      )}
                      <button
                        className="sg-button"
                        type="button"
                        aria-label={(candles ? '恢复全部采集 ' : '恢复采集成交 ') + name}
                        onClick={() => choose(name, 'full', candles ? 'candles_only' : 'reference')}
                      >
                        {candles ? '恢复全部采集' : '恢复采集成交'}
                      </button>
                    </div>
                  </li>
                );
              })}
          </ul>
          {pendingRows.map(row => (
            <p className="sg-muted" key={row.symbol + row.valid_from}>
              {row.symbol} · {pendingPhrase(row)} · 将于 {utc(row.valid_to ?? row.valid_from)} UTC
              生效
            </p>
          ))}
          <form
            className="cm-add"
            onSubmit={event => {
              event.preventDefault();
              choose(symbol, 'candles_only');
            }}
          >
            <label>
              加入观察队列
              <input
                aria-label="加入观察队列"
                placeholder="输入币名，如 HYPE"
                value={symbol}
                onChange={event => setSymbol(event.target.value)}
              />
            </label>
            <button className="sg-button cm-primary" type="submit">
              设为仅 K 线
            </button>
            <button
              className="sg-button"
              type="button"
              onClick={() => choose(symbol, 'reference')}
            >
              设为参考币
            </button>
          </form>
        </>
      )}
      {message && <p role="status">{message}</p>}
      {error && !pending && <p role="alert">{error}</p>}
      <Dialog.Root
        open={!!pending}
        onOpenChange={open => {
          if (!open && !saving) setPending(undefined);
        }}
      >
        <Dialog.Portal>
          <Dialog.Overlay className="sg cm-overlay" />
          <Dialog.Content className="sg sg-panel cm-dialog">
            <Dialog.Title>确认采集范围变更</Dialog.Title>
            <Dialog.Description>{description}</Dialog.Description>
            {error && <p role="alert">{error}</p>}
            <p className="sg-muted">{footnote}</p>
            <div>
              <button
                className="sg-button"
                type="button"
                disabled={saving}
                onClick={() => setPending(undefined)}
              >
                取消
              </button>
              <button
                className="sg-button cm-primary"
                type="button"
                disabled={saving}
                onClick={() => void save()}
              >
                {saving ? '保存中…' : '确认切换'}
              </button>
            </div>
          </Dialog.Content>
        </Dialog.Portal>
      </Dialog.Root>
    </section>
  );
}
