import { useEffect, useState } from 'react';
import { Alert, Button, Card, Col, Descriptions, Input, Popconfirm, Row, Space, Typography } from 'antd';
import { useQueryClient } from '@tanstack/react-query';
import { errorMessage } from '../api';
import { authHttp } from '../auth';
import StatusTag from './StatusTag';
import type { JevBotStatusResponse, JevKeyStatus } from '../types';
import { JEV_BOT_QUERY_KEY, useJevBotStatus } from '../pages/slotsData';
import { signedPercent } from '../pages/deskData';

const JEV_KEY_ENDPOINT = '/api/settings/jev-config';
const JEV_BOT_ENDPOINT = '/api/exchanges/okx/bot/jev';

export default function JevSettings() {
  const queryClient = useQueryClient();
  const [keyStatus, setKeyStatus] = useState<JevKeyStatus>();
  const [apiKey, setApiKey] = useState('');
  const [busy, setBusy] = useState('');
  const [notice, setNotice] = useState<{ type: 'success' | 'error'; text: string }>();
  const botQuery = useJevBotStatus();
  const bot: JevBotStatusResponse | undefined = botQuery.data;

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
      await queryClient.invalidateQueries({ queryKey: JEV_BOT_QUERY_KEY });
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
      await queryClient.invalidateQueries({ queryKey: JEV_BOT_QUERY_KEY });
    } catch (cause) {
      setNotice({ type: 'error', text: errorMessage(cause) });
    } finally {
      setBusy('');
    }
  }

  async function toggleBot(nextEnabled: boolean) {
    if (!bot) return;
    setBusy('bot');
    setNotice(undefined);
    try {
      await authHttp.put(
        JEV_BOT_ENDPOINT,
        {
          enabled: nextEnabled,
          pct: bot.pct,
          max_positions: Math.min(2, bot.max_positions || 2),
          daily_loss_pct: bot.daily_loss_pct,
        },
        { params: { env: 'demo' } },
      );
      await queryClient.invalidateQueries({ queryKey: JEV_BOT_QUERY_KEY });
      setNotice({
        type: 'success',
        text: nextEnabled ? '已开启模拟自动下单（未验证，仅模拟盘，最多 2 仓）。' : '已关闭模拟自动下单。',
      });
    } catch (cause) {
      setNotice({ type: 'error', text: errorMessage(cause) });
    } finally {
      setBusy('');
    }
  }

  const sb = bot?.scoreboard;
  const hitText = sb?.hit_rate != null ? `${(sb.hit_rate * 100).toFixed(1)}%` : '—';
  const randHitText = sb?.random_hit_rate != null ? `${(sb.random_hit_rate * 100).toFixed(1)}%` : '—';
  const ruleHitText = sb?.rule_top2_hit_rate != null ? `${(sb.rule_top2_hit_rate * 100).toFixed(1)}%` : '—';

  return (
    <section aria-label="Jev 选币与模拟自动下单" style={{ marginTop: 14 }}>
      <Row gutter={[10, 10]}>
        <Col xs={24} xl={15}>
          <Card size="small" title="Jev API Key（独立加密槽位）" extra={<span className="note">仅发送市场与槽位数据</span>}>
            {notice && (
              <Alert
                showIcon
                type={notice.type === 'error' ? 'warning' : 'success'}
                message={notice.text}
                style={{ marginBottom: 10 }}
              />
            )}
            <Typography.Paragraph type="secondary" style={{ marginBottom: 10 }}>
              Jev（TypeSafe AI System One，schema jev-v2-long）从最多 8 个做多进场槽位中筛选最多 2 笔多头候选；见顶信号作为离场信号由机器人每分钟监控平仓；仅发送市场与槽位状态，不发送账户余额或 UID，不覆盖 DeepSeek 配置。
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
            title="Jev 状态与模拟自动下单（未验证）"
            extra={
              <StatusTag
                value={keyStatus?.configured ? 'completed' : 'unknown'}
                label={keyStatus?.configured ? 'Jev 已接入' : 'Jev 未接入'}
              />
            }
          >
            <Descriptions
              size="small"
              column={1}
              items={[
                { key: 'key', label: 'Jev Key', children: keyStatus?.masked_api_key || '—' },
                { key: 'model', label: '模型', children: keyStatus?.model || 'jev-latest' },
                {
                  key: 'shadow',
                  label: '影子计分板',
                  children: sb
                    ? `n=${sb.n} · 胜率 ${hitText}（门槛 >38% / n≥30）· 随机2 ${randHitText} · 规则前2 ${ruleHitText} · 信号离场 ${signedPercent(sb.signal_exit_avg_ret ?? null)} vs 仅括号 ${signedPercent(sb.bracket_avg_ret ?? null)}`
                    : '—',
                },
              ]}
            />
            {bot && (
              <div style={{ marginTop: 10 }}>
                <Popconfirm
                  title="开启模拟自动下单（未验证）？"
                  description="仅使用 OKX 模拟盘，最多 2 仓、24h 冷却，绝不触碰实盘密钥。"
                  okText="确认开启"
                  cancelText="取消"
                  disabled={bot.enabled || !!busy || !bot.key_configured || !bot.demo_key_configured}
                  onConfirm={() => void toggleBot(true)}
                >
                  <Button
                    role="switch"
                    aria-label="模拟自动下单（未验证）"
                    aria-checked={bot.enabled}
                    loading={busy === 'bot'}
                    disabled={!!busy || (!bot.enabled && (!bot.key_configured || !bot.demo_key_configured))}
                    onClick={() => {
                      if (bot.enabled) void toggleBot(false);
                    }}
                  >
                    模拟自动下单（未验证）：{bot.enabled ? '已开启' : '已关闭'}
                  </Button>
                </Popconfirm>
              </div>
            )}
          </Card>
        </Col>
      </Row>
    </section>
  );
}
