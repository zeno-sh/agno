-- =============================================================================
-- 迁移脚本：000_init_agentos_schema.sql
-- 适用版本：PostgreSQL 18 + pgvector（全新生产库首次初始化）
-- 用途说明：
--   在 PostgreSQL 首次空库初始化时启用 pgvector 扩展并预建 Agno 原生 schema
--   `agentos`，确保网关运行时在 `create_schema=False` 保护下仍可正常读写
--   Agno 表结构。所有语句均幂等，绝不修改或删除已有数据。
-- =============================================================================

BEGIN;

CREATE EXTENSION IF NOT EXISTS vector;
CREATE SCHEMA IF NOT EXISTS agentos;

COMMENT ON SCHEMA agentos IS 'Agno AgentOS 原生会话与运行持久化命名空间';

COMMIT;
