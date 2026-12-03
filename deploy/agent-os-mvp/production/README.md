# 公司私有 Skill 平台生产高可用部署运维手册

本目录提供 `/v1` 员工云端会话网关的生产级高可用容器编排、Nginx 反向代理、镜像构建、配置模板与无中断滚动升级脚本。面向多副本无状态部署设计，支持 **Skill 发布零中断热重载** 与 **网关代码零中断滚动升级**。

## 1. 架构拓扑与安全边界

```text
员工桌面客户端（公司插件）
        │  HTTP / SSE (Bearer Token + Idempotency-Key + Last-Event-ID)
        ▼
┌──────────────────────────────────────────────────────────┐
│  Nginx (nginx:1.27-alpine)  对外监听 :7778                │
│  - /internal/*             -> 403 Forbidden（严格隔离）   │
│  - /agents /sessions /docs -> 404 Not Found              │
│  - /v1/turns/*/events      -> SSE 透传（禁用缓冲，600s）  │
│  - /v1/auth/*              -> 鉴权透传（禁用重试/禁记体） │
│  - GET 幂等接口             -> 502/503/504 自动切健康副本 │
└──────────────────┬────────────────────┬──────────────────┘
                   │                    │
                   ▼                    ▼
     ┌───────────────────────┐  ┌───────────────────────┐
     │ gateway-1 (:7778)     │  │ gateway-2 (:7778)     │
     │ INSTANCE_ID=gateway-1 │  │ INSTANCE_ID=gateway-2 │
     │ 127.0.0.1:17781(运维)  │  │ 127.0.0.1:17782(运维)  │
     │ stop_grace_period 120s│  │ stop_grace_period 120s│
     └───────┬──────┬────────┘  └────────┬──────┬───────┘
             │      │                    │      │
     ┌───────┴──────┼────────────────────┴──────┼───────┐
     ▼              ▼                           ▼       ▼
┌──────────┐  ┌──────────┐               ┌───────────┐ ┌───────────────┐
│PostgreSQL│  │ Redis 7  │               │artifacts  │ │published/ (RO)│
│18+pgvec  │  │ AOF 512M │               │共享产物卷  │ │宿主机共享只读  │
│company_v1│  │ Pub/Sub  │               │/app/data  │ │私有 Skill 目录 │
│agentos   │  │ 热重载广播│               └───────────┘ └───────────────┘
└──────────┘  └──────────┘
```

关键设计约束：

- **无状态网关双副本**：所有会话、轮次、幂等键、SSE 游标、产物元数据及多员工 BFF 鉴权会话持久化于 PostgreSQL `company_v1` schema；跨副本实时事件推送、取消广播与 Skill 热重载广播经由 Redis Pub/Sub 同步。
- **内部运维隔离**：`/internal/reload-skills`、`/internal/drain`、`/internal/status` 只能通过宿主机回环端口（`127.0.0.1:17781` / `127.0.0.1:17782`）或容器内 `docker compose exec` 访问，且需携带 `X-Internal-Token`；外部 Nginx 入口对 `/internal/*` 一律返回 `403`。
- **非 root 容器运行**：网关镜像以非特权用户 `agentos`（UID 10001）运行，私有 Skill 目录以 `:ro` 只读挂载。

## 2. 目录清单

| 文件 | 说明 |
| --- | --- |
| `docker-compose.prod.yml` | 完整高可用编排（PostgreSQL 18 + Redis 7 + `gateway-1` + `gateway-2` + Nginx） |
| `Dockerfile.gateway` | 基于 `python:3.12-slim` 的非 root 员工网关镜像 |
| `requirements-prod.txt` | 网关生产依赖清单 |
| `nginx/gateway.conf` | 负载均衡、安全隔离、`/v1/auth/*` 禁重试、SSE 零缓冲与故障摘流配置 |
| `config/prod.example.json` | 生产配置模板（含 ERP OAuth 2.0 与 RBAC 样例，仅含占位符，严禁将真实 `prod.json` 提交至 Git） |
| `migrations/001_company_v1_pg.sql` | PostgreSQL `company_v1` schema 会话/轮次/事件/产物初始化 DDL（首次启动自动挂载执行） |
| `migrations/002_company_v1_auth_pg.sql` | PostgreSQL `company_v1` schema 多员工鉴权会话与 Refresh Token 迁移 DDL（首次启动按序自动执行，存量库可幂等增量执行） |
| `scripts/rolling-deploy.sh` | 逐副本排空、重建与就绪校验的零中断滚动升级脚本 |

## 3. 首次部署步骤

以下步骤在目标生产服务器执行（假设代码位于 `/opt/agent-os/deploy/agent-os-mvp/production`）：

### 3.1 准备共享目录与生产配置

```bash
cd /opt/agent-os/deploy/agent-os-mvp/production

# 1. 创建宿主机共享私有 Skill 发布目录及配置软链（与 skill-tools --remote-root /opt/agent-os 对齐）
mkdir -p /opt/agent-os/mvp/private-skills/published /opt/agent-os/config

# 2. 生成真实生产配置并收敛权限为 0600（严禁提交至代码仓库）
cp config/prod.example.json config/prod.json
chmod 600 config/prod.json
ln -sfn /opt/agent-os/deploy/agent-os-mvp/production/config/prod.json /opt/agent-os/config/prod.json
# 编辑 config/prod.json，替换所有 <CHANGE_ME_*> 与 REPLACE_WITH_* 占位符：
#   - employee_token（仅 legacy_static / hybrid 模式使用）与 internal_admin_token（建议 32 字节以上随机串）
#   - auth.erp_oauth2.*（正式 ERP 后端地址、SSO 页面地址、client_id、client_secret 与租户列表）
#   - database_url / v1_store_url 中的 PostgreSQL 密码
#   - redis_url 中的 Redis 密码
#   - base_url / api_key（正式模型网关地址与密钥）
#   - secrets 中各私有 Skill 所需凭据

# 3. 编写 Compose 环境变量文件 .env（同样设置 0600，不提交 Git）
cat <<'EOF' > .env
POSTGRES_DB=agentos_prod
POSTGRES_USER=agentos_app
POSTGRES_PASSWORD=<替换为与 prod.json 一致的强密码>
REDIS_PASSWORD=<替换为与 prod.json 一致的强密码>
PUBLISHED_SKILLS_DIR=/opt/agent-os/mvp/private-skills/published
GATEWAY_CONFIG_FILE=./config/prod.json
GATEWAY_LISTEN_PORT=7778
GATEWAY_1_INTERNAL_PORT=17781
GATEWAY_2_INTERNAL_PORT=17782
# 可选：若不希望将 ERP 密钥写入 prod.json，可通过以下环境变量覆盖（留空则回退读取 prod.json）
# AGENTOS_ERP_BASE_URL=https://erp.internal.example.com
# AGENTOS_ERP_CLIENT_ID=ai-workspace
# AGENTOS_ERP_CLIENT_SECRET=<替换为 ERP OAuth2 客户端密钥>
EOF
chmod 600 .env
```

### 3.2 启动集群并验证

```bash
# 校验编排语法
docker compose -f docker-compose.prod.yml config --quiet

# 构建并拉起全套服务
docker compose -f docker-compose.prod.yml up -d --build

# 确认全部容器状态为 healthy
docker compose -f docker-compose.prod.yml ps
```

### 3.3 部署后冒烟验收

```bash
# 1. 确认外部入口存活与就绪探针返回 200
curl -fsS http://127.0.0.1:7778/healthz
curl -fsS http://127.0.0.1:7778/readyz

# 2. 确认安全隔离生效（/internal/* 必须为 403，/agents /sessions /docs 必须为 404）
curl -s -o /dev/null -w '/internal/status -> %{http_code}\n' http://127.0.0.1:7778/internal/status
curl -s -o /dev/null -w '/agents          -> %{http_code}\n' http://127.0.0.1:7778/agents
curl -s -o /dev/null -w '/sessions        -> %{http_code}\n' http://127.0.0.1:7778/sessions
curl -s -o /dev/null -w '/docs            -> %{http_code}\n' http://127.0.0.1:7778/docs

# 3. 确认鉴权入口与技能目录正常返回
# 3a. erp_oauth2 模式：先验证租户列表（公开端点），再通过 POST /v1/auth/login 或 SSO 换取员工 Access Token
curl -fsS http://127.0.0.1:7778/v1/auth/tenants
# 3b. 携带登录签发的 Access Token（或 legacy_static / hybrid 模式下的 employee_token）验证 /v1/me 与 /v1/skills
curl -fsS -H "Authorization: Bearer <ACCESS_OR_EMPLOYEE_TOKEN>" http://127.0.0.1:7778/v1/me
curl -fsS -H "Authorization: Bearer <ACCESS_OR_EMPLOYEE_TOKEN>" http://127.0.0.1:7778/v1/skills
```

## 4. ERP OAuth 2.0 多员工登录与 RBAC 权限配置

生产环境通过 BFF（Backend-for-Frontend）模式对接公司芋道 ERP OAuth 2.0：员工在客户端经 ERP 账号密码登录或浏览器 SSO 授权登录，由网关统一换取并校验 ERP 身份、角色与权限标识，再向客户端签发短效 Access Token 与可轮换 Refresh Token，所有会话、轮次与产物按真实 `employee_id` 严格隔离。

### 4.1 在芋道 ERP 后台创建 `ai-workspace` OAuth2 客户端

登录芋道 ERP 管理后台，进入 **系统管理 -> OAuth 2.0 -> 应用管理 -> 新增**，按以下字段准确配置：

| 后台字段 | 数据库/协议对应字段 | 推荐配置值 | 说明 |
| --- | --- | --- | --- |
| 客户端编号 | `client_id` | `ai-workspace` | 与 `config/prod.json` 中 `auth.erp_oauth2.client_id` 保持一致 |
| 客户端密钥 | `secret` | `<32 字节以上高强度随机串>` | 仅填入生产 `config/prod.json` 的 `auth.erp_oauth2.client_secret` 或 `.env` 的 `AGENTOS_ERP_CLIENT_SECRET`，严禁提交 Git |
| 应用名 | `name` | `AI 工作台` | 员工在 ERP 授权页看到的应用展示名称 |
| 应用图标 | `logo` | 公司内部应用图标 URL（可选） | 按企业视觉规范配置 |
| 状态 | `status` | `开启 (0)` | 停用后网关无法换取或刷新 ERP 令牌 |
| 访问令牌有效期 | `access_token_validity_seconds` | `1800` | 单位秒（30 分钟），建议与 `auth.access_token_ttl_sec` 对齐或略大 |
| 刷新令牌有效期 | `refresh_token_validity_seconds` | `2592000` | 单位秒（30 天），与 `auth.refresh_token_ttl_sec` 对齐 |
| 授权类型 | `authorized_grant_types` | `authorization_code`、`refresh_token`、`password` | 仅使用浏览器 SSO 跳转且关闭 `password_login_enabled` 时，可只勾选 `authorization_code` 与 `refresh_token` |
| 授权范围 | `scopes` | `user.read` | 与 `auth.erp_oauth2.scopes` 一致，用于读取员工基础信息与权限 |
| 自动授权范围 | `auto_approve_scopes` | `user.read` | 建议勾选，员工首次 SSO 授权时自动放行，减少额外确认步骤 |
| 可重定向的 URI | `redirect_uris` | 客户端/桌面端实际回调 URI 白名单 | 逐条登记正式允许的回调地址（例如本地桌面端回环回调地址或统一 SSO 中转回调页），禁止配置通配符 |

> 多租户说明：确认 `auth.erp_oauth2.tenants` 中的租户 ID 与名称（样例中为 `1: st`、`202: 斯域电商`、`204: starLY`）与 ERP 生产库 `system_tenant` 一致，并核实 `ai-workspace` 客户端在对应租户下处于启用状态。

### 4.2 在芋道 ERP 菜单管理配置 Skill 按钮权限（可选）

除按 ERP 角色编码（`allowed_roles`）控制受限技能外，还可在芋道 ERP 中配置细粒度按钮权限标识 `ai:skill:<skill_id>`，实现无需修改网关配置文件即可在 ERP 后台动态赋权：

1. 进入 **系统管理 -> 菜单管理 -> 新增**，创建一个隐藏目录作为技能权限容器：
   - **菜单类型**：`目录`
   - **菜单名称**：`AI 工作台技能权限`
   - **路由地址**：`ai-workspace-skills`（占位路由，不挂载前端页面）
   - **菜单状态**：`开启`
   - **显示状态**：`隐藏`（避免在 ERP 业务侧边栏出现空白菜单入口）
2. 在该目录下，为每个需要细粒度授权的受限 Skill 新增一条 **按钮** 类型菜单：
   - **菜单类型**：`按钮`
   - **菜单名称**：对应 Skill 中文名（如 `亚马逊财务审计`、`只读数据库查询`）
   - **权限标识**：严格采用 `ai:skill:<skill_id>` 格式，例如：
     - `ai:skill:amazon-finance-audit`
     - `ai:skill:mysql-readonly`
   - **菜单状态**：`开启`
3. 进入 **系统管理 -> 角色管理**，选中目标业务角色并点击 **菜单权限**，勾选相应的 `ai:skill:<skill_id>` 按钮权限并保存。
4. 权限变更后，员工重新登录或等待 `auth.erp_recheck_interval_sec`（默认 `300` 秒）自动向 ERP 复核刷新后即生效，无需重启网关或重新发布 Skill。

### 4.3 切换鉴权模式与配置 `skill_access` 访问策略

在 `config/prod.json` 的 `auth` 配置段中，通过 `auth.mode` 控制鉴权切换节奏（详见 `config/prod.example.json`）：

| `auth.mode` | 行为说明 | 适用阶段 |
| --- | --- | --- |
| `legacy_static` | 仅校验顶层静态 `employee_token`，不依赖 ERP OAuth 2.0，所有请求映射到默认静态身份 | 历史单人测试环境或 ERP 故障时的紧急降级 |
| `hybrid` | 同时接受 ERP OAuth 2.0 BFF 会话令牌与历史静态 `employee_token` | 灰度迁移阶段，兼容尚未升级客户端的员工或存量冒烟脚本 |
| `erp_oauth2` | 强制走 ERP OAuth 2.0 多员工 BFF 登录与令牌刷新，彻底关闭静态 `employee_token` | **生产正式推荐模式** |

常用策略与密钥管理要点：

- **环境变量覆盖（可选）**：`docker-compose.prod.yml` 已在 `gateway-1` / `gateway-2` 中透传 `AGENTOS_ERP_BASE_URL`、`AGENTOS_ERP_CLIENT_ID`、`AGENTOS_ERP_CLIENT_SECRET`（默认空串不破坏无变量启动）。若需将密钥与配置文件分离管理，可在宿主机 `.env`（权限 `0600`）中设置上述变量覆盖 `prod.json` 的对应字段。
- **Skill 可见性与 RBAC 裁决（`auth.skill_access`）**：
  - `admin_roles`（默认 `["super_admin", "tenant_admin"]`）：命中管理员角色的员工拥有全部受限 Skill 的访问权限；
  - `default_skill_visibility`（默认 `all_employees`）：未列入 `skill_access` 的普通 Skill 对全体已登录员工可见可用；
  - `skill_access.<skill_id>`：为受限 Skill（如 `amazon-finance-audit`、`mysql-readonly`）声明 `visibility`、`allowed_roles` 与 `required_permissions`。员工命中 `admin_roles`、`allowed_roles` 或 ERP 颁发的 `required_permissions`（`ai:skill:<skill_id>`）时获准访问；未授权员工在 `/v1/skills` 中不可见且直接调用返回 `403`。
- **Nginx 反向代理安全约束**：`nginx/gateway.conf` 已为 `/v1/auth/` 配置专用路由并显式设置 `proxy_next_upstream off`，防止非幂等的登录、刷新与 SSO 换取请求在副本间重放导致 Refresh Token 轮换冲突；同时严禁在 Nginx 访问或错误日志中记录 `Authorization` 请求头或请求/响应 body。

### 4.4 PostgreSQL 鉴权表迁移（`002_company_v1_auth_pg.sql`）

`002_company_v1_auth_pg.sql` 在 `company_v1` schema 下创建多员工 BFF 鉴权会话与 Refresh Token 持久化表，全程幂等（`IF NOT EXISTS`），绝不触碰 Agno 原生 schema：

1. **全新空库首次部署（自动执行）**：
   - `docker-compose.prod.yml` 已在 `postgres` 服务挂载 `./migrations/001_company_v1_pg.sql` 与 `./migrations/002_company_v1_auth_pg.sql` 至 `/docker-entrypoint-initdb.d/`（只读 `:ro`）。空数据卷首次初始化时，PostgreSQL 会按文件名顺序自动执行 `001` 与 `002`。
2. **存量生产库增量升级（手动执行一次）**：
   - 若 `pgdata` 数据卷已存在历史数据，`/docker-entrypoint-initdb.d/` 不会重复执行，升级网关镜像前须先逻辑备份再手动导入 `002` 脚本：
   ```bash
   cd /opt/agent-os/deploy/agent-os-mvp/production

   # 1. 执行迁移前逻辑备份
   docker compose -f docker-compose.prod.yml exec -T postgres \
     pg_dump -U "${POSTGRES_USER:-agentos_app}" -Fc "${POSTGRES_DB:-agentos_prod}" \
     > "backup-before-002-auth-$(date +%Y%m%d-%H%M%S).dump"

   # 2. 幂等执行 002 鉴权表增量迁移
   docker compose -f docker-compose.prod.yml exec -T postgres \
     psql -v ON_ERROR_STOP=1 -U "${POSTGRES_USER:-agentos_app}" -d "${POSTGRES_DB:-agentos_prod}" \
     < migrations/002_company_v1_auth_pg.sql

   # 3. 核查 company_v1 schema 表清单
   docker compose -f docker-compose.prod.yml exec -T postgres \
     psql -U "${POSTGRES_USER:-agentos_app}" -d "${POSTGRES_DB:-agentos_prod}" \
     -c '\dt company_v1.*'
   ```

## 5. Skill 零中断热发布命令

私有 Skill 仓库（`ai-workspace-private-skills`）已升级为**零中断热重载优先发布**模式。生产环境发布、回退与下架 **强烈建议携带 `--no-restart-fallback`**，防止误触发进程重启导致在途 SSE 中断。

### 5.1 发布新版本 Skill（零断流）

```bash
cd /path/to/ai-workspace-private-skills

# 1. 本地离线校验与演练
uv run --frozen skill-tools publish skills/<skill-id> --dry-run

# 2. 零中断热发布（触发 gateway-1 /internal/reload-skills，由 Redis 自动广播同步 gateway-2）
uv run --frozen skill-tools publish skills/<skill-id> \
  --host <生产服务器IP> \
  --remote-root /opt/agent-os \
  --reload-url http://127.0.0.1:17781/internal/reload-skills \
  --no-restart-fallback
```

若需要显式逐节点校验热重载（例如未启用 Redis 广播或需双端确认），可用英文逗号分隔多节点 URL：

```bash
uv run --frozen skill-tools publish skills/<skill-id> \
  --host <生产服务器IP> \
  --remote-root /opt/agent-os \
  --reload-url http://127.0.0.1:17781/internal/reload-skills,http://127.0.0.1:17782/internal/reload-skills \
  --no-restart-fallback
```

预期关键输出：`HOT_RELOAD_OK generation=<G> broadcast=true` 与 `LIVE_VERIFIED <skill-id>@<version>`，全过程不重启容器、不断开任何在线 SSE 对话。

### 5.2 原子回退与下架（同样零中断）

```bash
# 回退到上一版本或指定版本
uv run --frozen skill-tools rollback <skill-id> \
  --host <生产服务器IP> \
  --remote-root /opt/agent-os \
  --reload-url http://127.0.0.1:17781/internal/reload-skills \
  --no-restart-fallback

# 下架 Skill（仅移除 current 软链，保留 releases 历史）
uv run --frozen skill-tools unpublish <skill-id> \
  --host <生产服务器IP> \
  --remote-root /opt/agent-os \
  --reload-url http://127.0.0.1:17781/internal/reload-skills \
  --no-restart-fallback
```

> 仅针对尚未升级热重载接口的旧版测试机时，可省略 `--no-restart-fallback`（遇 404 自动告警并降级 `systemctl restart`）；确需强制重启时传 `--force-restart`。

## 6. 网关代码滚动升级流程

当升级 `runtime/*.py`、`requirements-prod.txt` 或镜像依赖时，使用内置滚动脚本实现双副本无中断替换：

```bash
cd /opt/agent-os/deploy/agent-os-mvp/production

# 默认按顺序滚动更新 gateway-1 -> gateway-2
./scripts/rolling-deploy.sh

# 如已预先推送带版本标签的镜像，可跳过构建直接滚动替换：
GATEWAY_IMAGE_TAG=20261126.1 ./scripts/rolling-deploy.sh --no-build

# 若要求严格排空（超时仍有在途轮次即中止），附加 --strict-drain：
./scripts/rolling-deploy.sh --strict-drain --drain-timeout 100
```

脚本执行步骤：

1. **预检与预构建**：校验 Compose 文件、`config/prod.json` 合法性及 `internal_admin_token`，在摘流前完成新镜像构建；
2. **对端健康确认与优雅摘流**：确认另一副本 `/readyz == 200` 后，对目标副本调用 `POST /internal/drain`，使其 `/readyz` 返回 `503`，等待 Nginx 自动将其摘出转发池；
3. **排空等待**：轮询 `GET /internal/status` 直到 `active_turns == 0`（受 `stop_grace_period: 120s` 与 `--timeout-graceful-shutdown 120` 双重保护）；
4. **单副本重建**：执行 `docker compose -f docker-compose.prod.yml up -d --no-deps --build <service>`；
5. **就绪验收与 Nginx 平滑重载**：轮询新副本 `/readyz` 返回 `200` 后执行 `nginx -s reload` 刷新容器上游 IP（不中断活跃 SSE），再切换至下一个副本；若单副本就绪失败则立即中止，保留健康对端继续提供服务。

## 7. 故障演练与回退步骤

### 7.1 故障演练清单（建议上线前执行）

1. **单副本宕机自动摘流**：
   - 在持续发起 `GET /v1/skills` 与真实对话期间，执行 `docker compose -f docker-compose.prod.yml stop gateway-1`。
   - 预期：Nginx 在 2 次探测失败内（≤5s）将流量全部切至 `gateway-2`，`/readyz` 与 `/v1/skills` 持续返回 200。
   - 恢复：`docker compose -f docker-compose.prod.yml start gateway-1` 并执行 `docker compose -f docker-compose.prod.yml exec -T nginx nginx -s reload`。
2. **SSE 断线 `Last-Event-ID` 续读**：
   - 启动一个多步轮次并记录已收到的最后事件 `id: <N>`，人为中断客户端连接后携带 `Last-Event-ID: <N>` 重连 `/v1/turns/<id>/events`。
   - 预期：无论命中 `gateway-1` 还是 `gateway-2`，均从 PostgreSQL 补发 `seq > N` 的全部事件并无缝衔接后续实时增量直至 `terminal`。
3. **异常 Skill 热重载自动回退（422 演练）**：
   - 发布含非法清单或缺失 `secretRefs` 的测试 Skill；网关热重载返回 `422` 后，发布工具自动还原 `current` 软链且不重启容器，在线服务不受任何影响。

### 7.2 网关版本回退

1. **基于镜像标签回退（推荐）**：
   ```bash
   GATEWAY_IMAGE_TAG=<上一稳定版本标签> ./scripts/rolling-deploy.sh --no-build
   ```
2. **基于 Git 提交回退**：
   - 切回上一稳定提交后重新执行 `./scripts/rolling-deploy.sh`，逐副本无中断回滚。
3. **PostgreSQL 备份与恢复提示**：
   - 涉及数据库结构变更前先执行逻辑备份：
     ```bash
     docker compose -f docker-compose.prod.yml exec -T postgres \
       pg_dump -U "${POSTGRES_USER:-agentos_app}" -Fc "${POSTGRES_DB:-agentos_prod}" \
       > "backup-$(date +%Y%m%d-%H%M%S).dump"
     ```
   - 切勿在未备份的情况下删除 `pgdata` 数据卷或覆盖 `migrations/001_company_v1_pg.sql`、`migrations/002_company_v1_auth_pg.sql`。
