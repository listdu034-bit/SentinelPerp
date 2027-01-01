# 交易所账户接入

在「设置 › 交易所」选择交易所。目前仅支持 OKX **实盘**（`env = 'live'`，模拟盘入口与后端代码已于 2026-12-19 移除）。Binance、Bybit 和 Bitget 在列表中显示为「暂未支持」。为 OKX 填写 API Key、Secret Key 和 Passphrase，服务会在保存前读取账户配置并验证密钥（要求绑定服务器出口 IP 且无提现权限）。保存后可在「账户」查看实盘数据。

- 在 OKX 创建与环境对应的密钥并绑定服务出口 IP。仅查看账户时配置「读取」，需要下单时再配置「交易」。服务拒绝带「提现」权限的密钥。
- 密钥和验证时取得的元数据用 AI 设置使用的 Fernet 密钥加密，按交易所和环境分别存为 `exchange_<exchange>_<env>.enc`。设置页显示掩码、权限、IP 绑定状态和保存时间，可删除密钥。
- 账户页读取账户配置、账户权益、可用 USDT、未实现盈亏、永续合约持仓、挂单和近 7 天成交。OKX 成交最多读取 5 页，每页 100 条。服务端按交易所和环境缓存账户快照 10 秒，页面可见时每 30 秒刷新。
- OKX 实盘支持默认关闭、需口令确认的自动交易机器人（`/api/exchanges/okx/bot/live-auto`）。参见 [交易与权限说明](TRADING.md)。

每个受支持的交易所（OKX、Binance）在「设置 › 交易所」右侧都配有独立的「下单设置」面板，按 `(exchange, env)` 存入 `public.exchange_order_settings`（通过 `PUT /api/exchanges/{exchange}/order-settings/{env}` 写入，随 `GET /api/exchanges` 的 `order_settings` 字段返回）。三项参数分别为同时下几单（`max_orders`，1–100 整数）、每单金额（`order_usdt`，大于 0 且不超过 1,000,000 USDT 的保证金）和杠杆倍数（`leverage`，1–125 整数），无默认值；未保存过的交易所返回 `null`，若数据库不可用或表尚未创建，列表接口仍返回并通过 `order_settings_available: false` 标记读取失败。这些参数目前仅做保存，自动下单接入后才会使用，与 `trade_bot_settings` 相互独立。

## 添加交易所适配器

在 `backend/exchange/registry.py` 注册交易所标识、名称、环境和凭据字段，并提供一个创建只读客户端的工厂。客户端实现 `backend/exchange/contracts.py` 中的账户配置、余额、持仓、挂单和成交方法，将交易所响应转换为统一格式。验证时将提现权限映射为 `withdraw`，并使用共享错误类型报告认证失败和服务不可用。

`GET /api/exchanges` 从注册表返回表单字段、支持状态和各环境的密钥状态。密钥管理和账户 API 使用相同的交易所标识，因此添加适配器时可以复用现有接口、存储和页面。
