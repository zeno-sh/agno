-- =============================================================================
-- 迁移脚本：004_usage_ledger_pg.sql
-- 适用版本：PostgreSQL 18（多副本共享持久化）
-- 用途说明：
--   1. 为 company_v1.turns 增量补齐单轮消耗快照列 usage_json；
--   2. 创建 company_v1.usage_ledger 持久化计量流水表，按租户/员工、技能、会话轮次、
--      定时任务维度记录每次对话的大模型 Token（输入/输出/思考/缓存命中/总计）与
--      第三方数据源消耗（卖家精灵调用次数、Sorftime 消耗积分及调用次数）。
-- =============================================================================

BEGIN;

ALTER TABLE company_v1.turns
    ADD COLUMN IF NOT EXISTS usage_json TEXT;

COMMENT ON COLUMN company_v1.turns.usage_json IS '单轮 Token 与第三方数据源（卖家精灵次数 / Sorftime 积分）消耗明细 JSON 字符串';

CREATE TABLE IF NOT EXISTS company_v1.usage_ledger (
    turn_id TEXT PRIMARY KEY REFERENCES company_v1.turns (id) ON DELETE CASCADE,
    conversation_id TEXT NOT NULL,
    employee_id TEXT NOT NULL,
    skill_id TEXT NOT NULL,
    schedule_id TEXT,
    model_id TEXT,
    reasoning_effort TEXT,
    input_tokens BIGINT NOT NULL DEFAULT 0,
    output_tokens BIGINT NOT NULL DEFAULT 0,
    reasoning_tokens BIGINT NOT NULL DEFAULT 0,
    cache_read_tokens BIGINT NOT NULL DEFAULT 0,
    cache_write_tokens BIGINT NOT NULL DEFAULT 0,
    total_tokens BIGINT NOT NULL DEFAULT 0,
    sellersprite_calls BIGINT NOT NULL DEFAULT 0,
    sorftime_credits BIGINT NOT NULL DEFAULT 0,
    sorftime_calls BIGINT NOT NULL DEFAULT 0,
    datasources_json TEXT NOT NULL DEFAULT '[]',
    created_at TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_usage_ledger_emp_created
    ON company_v1.usage_ledger (employee_id, created_at DESC);

CREATE INDEX IF NOT EXISTS idx_usage_ledger_created
    ON company_v1.usage_ledger (created_at DESC);

CREATE INDEX IF NOT EXISTS idx_usage_ledger_skill_created
    ON company_v1.usage_ledger (skill_id, created_at DESC);

COMMENT ON TABLE company_v1.usage_ledger IS '云端技能单轮大模型 Token 与外部业务数据源消耗持久化流水表';
COMMENT ON COLUMN company_v1.usage_ledger.turn_id IS '关联轮次唯一标识（主键幂等覆盖）';
COMMENT ON COLUMN company_v1.usage_ledger.employee_id IS '归属租户与员工复合标识（如 t1:u88）';
COMMENT ON COLUMN company_v1.usage_ledger.skill_id IS '执行的云端技能标识';
COMMENT ON COLUMN company_v1.usage_ledger.schedule_id IS '由定时任务触发时的任务标识（手动对话为 NULL）';
COMMENT ON COLUMN company_v1.usage_ledger.sellersprite_calls IS '本轮卖家精灵 MCP 实际调用次数（1 次调用 = 1 次消耗）';
COMMENT ON COLUMN company_v1.usage_ledger.sorftime_credits IS '本轮 Sorftime 实际消耗积分（按 2026-11-23 官方积分口径与余额差额核定）';
COMMENT ON COLUMN company_v1.usage_ledger.sorftime_calls IS '本轮 Sorftime 实际业务接口调用次数（不含 0 积分 CoinQuery 探活）';
COMMENT ON COLUMN company_v1.usage_ledger.datasources_json IS '本轮数据源逐接口调用与积分拆解 JSON 列表';

COMMIT;
