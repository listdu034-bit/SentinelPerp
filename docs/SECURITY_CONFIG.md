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

若选择无 HTTPS 公开 8080，密码和令牌将明文传输，这是使用者接受的风险。
必须将 `API_CORS_ORIGINS` 设为实际访问地址，使用 JSON 格式，例如
`["http://203.0.113.10:8080"]`，否则 WebSocket 会被 Origin 检查拒绝。
限流按真实客户端 IP 计算，依赖 Nginx 在认证、API 和 WebSocket 三处用
`X-Forwarded-For $remote_addr` 覆盖转发头，以及 API 设置 `FORWARDED_ALLOW_IPS="*"`；
8000 必须保持仅绑定 `127.0.0.1`，不得对外开放，外部流量只经 Nginx。

可使用 Nginx 或 Caddy 在入口终止 TLS，再转发到本机 8080；配置受信任证书、HTTP 到 HTTPS
跳转，并透传 WebSocket Upgrade/Connection 与正确的 Host 和来源信息，确保浏览器使用 WSS。
将 `API_CORS_ORIGINS` 配为实际 HTTPS 控制台 Origin（协议、主机、端口），同时供 CORS 和
WebSocket Origin 检查使用。外部流量应经 TLS 入口，避免直接访问明文 8080。

HTTPS 反向代理与 frontend 部署在同一台机器时，首选在部署环境设置
`FRONTEND_BIND=127.0.0.1`，使 8080 只接受本机连接。代理在其他机器时，
保留所需网卡绑定，并用防火墙限制只有代理能访问，阻止绕过 HTTPS 入口直连。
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

已有 `fernet.key` 的部署仅设置环境变量不会生效，启动日志会告警。优先使用离线迁移工具；
默认只预览，只有 `--apply` 才写入。不要手动删除旧密钥或让新密钥直接读取旧密文。
工具处理活动配置和所有存在的旧版密文，保留禁用标记；中断后保持服务停止并重跑。

Compose 完整维护步骤（在项目根目录执行，不使用 `down -v`）：

1. 停止所有共享设置卷的进程：`docker compose stop api backend`。
2. 备份整个设置卷到宿主机受保护目录（包含旧密钥，妥善保护）：

   ```sh
   mkdir -m 700 settings-backup
   docker compose run --rm --no-deps -T api python -c 'import sys, tarfile; t=tarfile.open(fileobj=sys.stdout.buffer, mode="w|"); t.add("/app/settings", arcname="settings"); t.close()' > settings-backup/settings.tar
   chmod 600 settings-backup/settings.tar
   ```

3. 在受保护的 `.env` 或部署环境配置合法的新 `SETTINGS_ENCRYPTION_KEY`。
4. 预览：`docker compose run --rm --no-deps api python -m backend.config.migrate_key`。
5. 应用：`docker compose run --rm --no-deps api python -m backend.config.migrate_key --apply`。
6. 成功后 `docker compose up -d api backend`，确认 AI 配置可读取且 AI 功能正常。
7. 将卷中 `backup-<UTC时间>-*/` 移到安全位置并从卷删除；其中有旧密钥和原密文。
   工具不会自动删除备份。迁移失败时保留全部备份并停止服务，核查后重跑或完整恢复
   原文件及旧环境设置，避免混用新旧密文。

只读核对：Compose 的服务名是 `api`，挂载 `api-settings:/app/settings`，
镜像工作目录 `/app`，含 `backend` 模块，无 ENTRYPOINT，命令可覆盖默认 CMD；
以 `sentinel` 用户运行，镜像创建的设置目录归该用户所有。已有卷若被人为更改权限，
需先由运维恢复正确属主；不要通过提权迁移绕过权限问题。

`/metrics` 的令牌同样在 24 小时后失效，匿名 Prometheus 抓取返回 401；长期抓取的令牌管理
方案尚未确定，不应假设匿名抓取或自动续期可用。
