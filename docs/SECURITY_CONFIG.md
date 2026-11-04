# 部署与安全配置

## JWT 与必需配置

控制台通过 `POST /auth/jwt/login` 提交用户名和密码，取得 JWT；业务 HTTP 请求携带
`Authorization: Bearer <token>`。登录有效期为 24 小时（`API_JWT_TTL_SECONDS=86400`），
Redis 保存带 TTL 的有效会话，退出会撤销当前会话。WebSocket 首帧认证和关闭码见
[认证说明](authentication.md)。`/metrics` 同样需要 Bearer 令牌；健康探针不要求登录。
API 文档默认关闭，只有 `API_DOCS_ENABLED=true` 时开放 `/docs`、`/redoc`、`/openapi.json`。

部署必须配置：

- `POSTGRES_PASSWORD` 和密码一致的 `DATABASE_URL`，URL 特殊字符需编码。
- 非空的 `API_AUTH_USERNAME`、独立随机的 `API_AUTH_PASSWORD`、至少 32 字符的 `API_JWT_SECRET`。
- 生产环境的 `SETTINGS_ENCRYPTION_KEY`，以及实际控制台来源的 `API_CORS_ORIGINS`。

可分别生成独立的密码与 JWT 密钥：

```sh
python3 -c "import secrets; print(secrets.token_urlsafe(48)); print(secrets.token_urlsafe(48))"
```

`backend/config/settings.py` 的认证配置校验由 API 和 collector 共用：

- 账号和密码都已配置，但签名密钥缺失或不足 32 字符：拒绝启动。
- 使用已知密码或签名密钥占位值：拒绝启动。
- 账号或密码为空：可以启动，但登录返回 503，所有业务接口拒绝访问（安全失败）。部署时必须配置，否则控制台无法使用。

Compose 另行拒绝缺失或为空的数据库密码和连接串。

曾有明文密码进入 Git 历史；若在任何环境使用过，必须更换，不要继续复用。
不要在日志、文档、前端 `VITE_*` 或版本库中保存真实凭据。

## 网络与 HTTPS

Compose 的 Redis 不发布宿主机端口；数据库只绑定 `127.0.0.1`，API 8000 也只绑定
`127.0.0.1`；frontend 默认将 8080 绑定所有网卡。数据库仍可由本机进程访问。
对外必须在 8080 前使用 HTTPS 反向代理，否则密码和令牌会以明文 HTTP 传输。

可使用 Nginx 或 Caddy 在入口终止 TLS，再转发到本机 8080；配置受信任证书、HTTP 到 HTTPS
跳转，并透传 WebSocket Upgrade/Connection 与正确的 Host 和来源信息，确保浏览器使用 WSS。
将 `API_CORS_ORIGINS` 配为实际 HTTPS 控制台 Origin（协议、主机、端口），同时供 CORS 和
WebSocket Origin 检查使用。外部流量应经 TLS 入口，避免直接访问明文 8080。

HTTPS 反向代理与 frontend 部署在同一台机器时，8080 仍在所有网卡上明文开放，
必须用防火墙限制为只有代理能访问，阻止外部绕过 HTTPS 入口直连。
Docker 发布的端口通常会绕过 `ufw`，不能只配置 `ufw`；应在云厂商安全组或
Docker 的 `DOCKER-USER` 链（使用 iptables 后端时）上限制访问，并从外部验证限制生效。
参见 [Docker 与防火墙](https://docs.docker.com/engine/network/packet-filtering-firewalls/)
及 [DOCKER-USER 规则](https://docs.docker.com/engine/network/firewall-iptables/)。


## AI 配置加密与密钥迁移

AI 配置保存到 `AI_SETTINGS_DIR/ai_config.enc`（默认 `/app/settings/ai_config.enc`），
Compose 将该目录挂载到共享的 `api-settings` 持久卷。保存配置无需重启。
`backend/config/key_store.py` 的 `_cipher` 优先级为：

1. 存在 `fernet.key` 时使用该文件，即使设置了环境变量也优先使用文件。
2. 文件不存在且 `SETTINGS_ENCRYPTION_KEY` 非空时使用环境变量。
3. 两者都没有时自动生成并持久保存 `fernet.key`。

生产环境应在首次保存配置前设置环境变量，生成命令：

```sh
python3 -c "from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())"
```

将输出保存到受保护的部署环境中，不提交 Git。密文与解密密钥均需安全备份；密钥丢失则
已保存配置无法解密。不要只备份密文，也不要直接删除或替换仍用于现有密文的密钥。

已有 `fernet.key` 的部署仅设置环境变量不会生效。切换前停止所有共享该目录的 API/collector
进程并备份整个设置目录，确认能使用旧密钥恢复。若环境变量使用原文件的同一个密钥，可在
受控维护期间配置该值，再将原密钥文件移出活动目录，重启并验证读取；保留受保护备份。
若要使用不同的新密钥，必须先用旧密钥安全解密，再用新密钥重新加密；当前没有自动轮换工具。
另一种做法是在备份后移出旧密文和密钥，再用已知的原始 AI 凭据重新保存配置。
后一做法涉及禁用标记、旧版密文和环境变量回退，应核查整个目录并在维护期间验证 AI 状态。
切勿让新密钥直接读取旧密文；失败时恢复旧文件及旧环境设置后再启动。
旧版 Key 的迁移读取另有路径分支，详见 [API 文档](API.md#ai-provider-settings)。

`/metrics` 的令牌同样在 24 小时后失效，匿名 Prometheus 抓取返回 401；长期抓取的令牌管理
方案尚未确定，不应假设匿名抓取或自动续期可用。
