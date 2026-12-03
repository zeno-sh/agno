-- =============================================================================
-- 迁移脚本：002_company_v1_auth_pg.sql
-- 适用版本：PostgreSQL 18（多副本共享持久化）
-- 用途说明：
--   为公司私有 Skill 平台 /v1 网关的 ERP OAuth 2.0 + BFF Token Exchange
--   鉴权能力建立独立持久化表 `company_v1.auth_sessions`。
-- 安全与隔离约定：
--   1. 所有对象均创建在独立 schema `company_v1` 内，绝不触碰底层框架原生 schema。
--   2. 全脚本采用 IF NOT EXISTS 与幂等 COMMENT ON，可安全重复执行。
--   3. 数据库仅持久化客户端令牌的 SHA-256 摘要（access_token_hash、refresh_token_hash），
--      不落盘明文客户端访问令牌或刷新令牌；ERP 上游令牌仅限服务端隔离保存且不下发客户端。
--   4. 时间字段统一存储定长 UTC ISO-8601 字符串（YYYY-MM-DDTHH:MM:SS.ffffffZ），
--      确保与本地 SQLite 后端排序与过期比较语义完全一致。
-- =============================================================================

BEGIN;

CREATE SCHEMA IF NOT EXISTS company_v1;

-- -----------------------------------------------------------------------------
-- 1. ERP BFF 认证会话表：auth_sessions
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS company_v1.auth_sessions (
    session_id TEXT PRIMARY KEY,
    employee_id TEXT NOT NULL,
    tenant_id BIGINT NOT NULL,
    tenant_name TEXT NOT NULL DEFAULT '',
    user_id BIGINT NOT NULL,
    username TEXT NOT NULL DEFAULT '',
    display_name TEXT NOT NULL DEFAULT '',
    dept_id BIGINT,
    dept_name TEXT NOT NULL DEFAULT '',
    avatar TEXT NOT NULL DEFAULT '',
    roles_json TEXT NOT NULL DEFAULT '[]',
    permissions_json TEXT NOT NULL DEFAULT '[]',
    access_token_hash TEXT NOT NULL,
    refresh_token_hash TEXT NOT NULL,
    access_expires_at TEXT NOT NULL,
    refresh_expires_at TEXT NOT NULL,
    erp_access_token TEXT NOT NULL DEFAULT '',
    erp_refresh_token TEXT NOT NULL DEFAULT '',
    erp_expires_at TEXT,
    last_erp_checked_at TEXT NOT NULL,
    revoked_at TEXT,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);

CREATE UNIQUE INDEX IF NOT EXISTS uq_auth_sessions_access_token_hash
    ON company_v1.auth_sessions (access_token_hash);

CREATE UNIQUE INDEX IF NOT EXISTS uq_auth_sessions_refresh_token_hash
    ON company_v1.auth_sessions (refresh_token_hash);

CREATE INDEX IF NOT EXISTS idx_auth_sessions_tenant_user
    ON company_v1.auth_sessions (tenant_id, user_id);

CREATE INDEX IF NOT EXISTS idx_auth_sessions_employee_id
    ON company_v1.auth_sessions (employee_id);

CREATE INDEX IF NOT EXISTS idx_auth_sessions_refresh_expires_at
    ON company_v1.auth_sessions (refresh_expires_at);

COMMENT ON TABLE company_v1.auth_sessions IS 'ERP OAuth 2.0 + BFF 令牌交换服务端会话持久化表（支持多副本共享鉴权与刷新轮换）';
COMMENT ON COLUMN company_v1.auth_sessions.session_id IS 'BFF 会话唯一标识（sess-<uuid>）';
COMMENT ON COLUMN company_v1.auth_sessions.employee_id IS '租户隔离的全局唯一员工标识（格式 t{tenant_id}:u{user_id}）';
COMMENT ON COLUMN company_v1.auth_sessions.tenant_id IS '芋道 ERP 租户数字标识（tenant-id）';
COMMENT ON COLUMN company_v1.auth_sessions.tenant_name IS '芋道 ERP 租户名称冗余快照';
COMMENT ON COLUMN company_v1.auth_sessions.user_id IS '芋道 ERP 租户内用户数字标识';
COMMENT ON COLUMN company_v1.auth_sessions.username IS '芋道 ERP 登录账号名';
COMMENT ON COLUMN company_v1.auth_sessions.display_name IS '员工展示姓名（优先取 ERP nickname，缺省回退 username）';
COMMENT ON COLUMN company_v1.auth_sessions.dept_id IS '员工所属部门标识（可为空）';
COMMENT ON COLUMN company_v1.auth_sessions.dept_name IS '员工所属部门名称快照';
COMMENT ON COLUMN company_v1.auth_sessions.avatar IS '员工头像地址快照';
COMMENT ON COLUMN company_v1.auth_sessions.roles_json IS '员工 ERP 角色编码列表 JSON 数组字符串';
COMMENT ON COLUMN company_v1.auth_sessions.permissions_json IS '员工 ERP 权限标识列表 JSON 数组字符串';
COMMENT ON COLUMN company_v1.auth_sessions.access_token_hash IS '下发给客户端的访问令牌（dsh_at_*）SHA-256 十六进制摘要';
COMMENT ON COLUMN company_v1.auth_sessions.refresh_token_hash IS '下发给客户端的刷新令牌（dsh_rt_*）SHA-256 十六进制摘要';
COMMENT ON COLUMN company_v1.auth_sessions.access_expires_at IS '客户端访问令牌过期时间（定长 UTC ISO-8601 字符串）';
COMMENT ON COLUMN company_v1.auth_sessions.refresh_expires_at IS '客户端刷新令牌过期时间（定长 UTC ISO-8601 字符串）';
COMMENT ON COLUMN company_v1.auth_sessions.erp_access_token IS '上游 ERP 访问令牌（仅服务端隔离保存，可选密文封装，绝不下发客户端）';
COMMENT ON COLUMN company_v1.auth_sessions.erp_refresh_token IS '上游 ERP 刷新令牌（仅服务端隔离保存，可选密文封装，绝不下发客户端）';
COMMENT ON COLUMN company_v1.auth_sessions.erp_expires_at IS '上游 ERP 访问令牌预计过期时间（定长 UTC ISO-8601 字符串，可为空）';
COMMENT ON COLUMN company_v1.auth_sessions.last_erp_checked_at IS '最近一次向 ERP 校验员工在职与权限状态的时间（定长 UTC ISO-8601 字符串）';
COMMENT ON COLUMN company_v1.auth_sessions.revoked_at IS '会话主动注销或因 ERP 拒绝被吊销的时间（未吊销时为 NULL）';
COMMENT ON COLUMN company_v1.auth_sessions.created_at IS '会话创建时间（定长 UTC ISO-8601 字符串）';
COMMENT ON COLUMN company_v1.auth_sessions.updated_at IS '会话最近更新时间（定长 UTC ISO-8601 字符串）';

COMMENT ON INDEX company_v1.uq_auth_sessions_access_token_hash IS '客户端访问令牌摘要唯一索引，支撑 O(1) Bearer 鉴权检索';
COMMENT ON INDEX company_v1.uq_auth_sessions_refresh_token_hash IS '客户端刷新令牌摘要唯一索引，支撑安全刷新轮换与旧令牌即时失效';
COMMENT ON INDEX company_v1.idx_auth_sessions_tenant_user IS '按租户与 ERP 用户定位会话的联合索引，支撑按员工批量运维与审计';
COMMENT ON INDEX company_v1.idx_auth_sessions_employee_id IS '按全局员工标识查询会话索引';
COMMENT ON INDEX company_v1.idx_auth_sessions_refresh_expires_at IS '按刷新令牌过期时间清理历史会话的巡检索引';

COMMIT;
