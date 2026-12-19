import { useEffect, useState } from 'react';
import { Alert, Button, Card, Col, Descriptions, Input, Popconfirm, Row, Space, Typography } from 'antd';
import { useQueryClient } from '@tanstack/react-query';
import { errorMessage } from '../api';
import { authHttp } from '../auth';
import { LIVE_AUTO_QUERY_KEY } from './LiveAutoCard';
import StatusTag from './StatusTag';
import type { JevKeyStatus } from '../types';

const JEV_KEY_ENDPOINT = '/api/settings/jev-config';
const EXITS_TEXT =
  '多：止损 −10% + 见顶离场 + 48h；空：止损 min(参考高点, +20%) + 48h；无止盈';

export default function JevSettings() {
  const queryClient = useQueryClient();
  const [keyStatus, setKeyStatus] = useState<JevKeyStatus>();
  const [apiKey, setApiKey] = useState('');
  const [busy, setBusy] = useState('');
  const [notice, setNotice] = useState<{ type: 'success' | 'error'; text: string }>();

  useEffect(() => {
    let active = true;
    authHttp
      .get<JevKeyStatus>(`${JEV_KEY_ENDPOINT}/status`)
      .then(({ data }) => {
        if (active) setKeyStatus(data);
      })
      .catch(() => {
        if (active) setKeyStatus({ configured: false, masked_api_key: null, base_url: null, model: null });
      });
    return () => {
      active = false;
    };
  }, []);

  async function saveKey() {
    const trimmed = apiKey.trim();
    if (!/^[\x21-\x7e]{8,4096}$/.test(trimmed)) {
      setNotice({ type: 'error', text: 'Jev Key 至少 8 位，不能包含空白字符' });
      return;
    }
    setBusy('save');
    setNotice(undefined);
    try {
      const { data } = await authHttp.post<JevKeyStatus>(JEV_KEY_ENDPOINT, {
        api_key: trimmed,
      });
      setKeyStatus(data);
      setApiKey('');
      setNotice({ type: 'success', text: 'Jev Key 已加密保存（独立于 DeepSeek 配置）。' });
      await queryClient.invalidateQueries({ queryKey: LIVE_AUTO_QUERY_KEY });
    } catch (cause) {
      setNotice({ type: 'error', text: errorMessage(cause) });
    } finally {
      setBusy('');
    }
  }

  async function deleteKey() {
    setBusy('delete');
    setNotice(undefined);
    try {
      await authHttp.delete(JEV_KEY_ENDPOINT);
      setKeyStatus({ configured: false, masked_api_key: null, base_url: null, model: null });
      setNotice({ type: 'success', text: 'Jev Key 已清除，Jev 筛选已回退为空仓观望。' });
      await queryClient.invalidateQueries({ queryKey: LIVE_AUTO_QUERY_KEY });
    } catch (cause) {
      setNotice({ type: 'error', text: errorMessage(cause) });
    } finally {
      setBusy('');
    }
  }

  return (
    <section aria-label="Jev 实盘自动选单配置" style={{ marginTop: 14 }}>
      <Row gutter={[10, 10]}>
        <Col xs={24} xl={15}>
          <Card size="small" title="Jev API Key（独立加密槽位）" extra={<span className="note">仅发送市场与候选池数据</span>}>
            {notice && (
              <Alert
                showIcon
                type={notice.type === 'error' ? 'warning' : 'success'}
                message={notice.text}
                style={{ marginBottom: 10 }}
              />
            )}
            <Typography.Paragraph type="secondary" style={{ marginBottom: 10 }}>
              Jev（TypeSafe AI System One，schema jev-v3）从候选池前 12 个可交易合约中选择最多 2 笔用于实盘自动交易；仅发送市场与候选池状态，不发送账户余额或 UID，不覆盖 DeepSeek 配置。
            </Typography.Paragraph>
            <Space.Compact style={{ width: '100%', marginBottom: 10 }}>
              <Input.Password
                aria-label="Jev API Key"
                autoComplete="new-password"
                value={apiKey}
                disabled={!!busy}
                placeholder={keyStatus?.configured ? '输入新 Jev Key 以替换' : '输入 TypeSafe AI Jev API Key'}
                onChange={event => setApiKey(event.target.value)}
              />
              <Button type="primary" loading={busy === 'save'} disabled={!!busy} onClick={() => void saveKey()}>
                保存 Jev Key
              </Button>
            </Space.Compact>
            <Space wrap>
              <Popconfirm
                title="清除已保存的 Jev Key？"
                description="清除后筛选器将保持空仓观望。"
                okText="确认清除"
                cancelText="取消"
                disabled={!keyStatus?.configured || !!busy}
                onConfirm={() => void deleteKey()}
              >
                <Button disabled={!keyStatus?.configured || !!busy} loading={busy === 'delete'}>
                  清除 Jev Key
                </Button>
              </Popconfirm>
            </Space>
          </Card>
        </Col>
        <Col xs={24} xl={9}>
          <Card
            size="small"
            title="实盘自动交易（Jev 选单）"
            extra={
              <StatusTag
                value={keyStatus?.configured ? 'completed' : 'unknown'}
                label={keyStatus?.configured ? 'Jev 已接入' : 'Jev 未接入'}
              />
            }
          >
            <Typography.Paragraph type="secondary" style={{ marginBottom: 8, fontSize: 12 }}>
              {EXITS_TEXT}
            </Typography.Paragraph>
            <Descriptions
              size="small"
              column={1}
              items={[
                { key: 'key', label: 'Jev Key', children: keyStatus?.masked_api_key || '—' },
                { key: 'model', label: '模型', children: keyStatus?.model || 'jev-latest' },
                {
                  key: 'live',
                  label: '开关与参数',
                  children: '请在「账户」页开启与配置实盘自动交易',
                },
              ]}
            />
          </Card>
        </Col>
      </Row>
    </section>
  );
}
