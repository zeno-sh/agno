-- =============================================================================
-- 迁移脚本：001_company_v1_pg.sql
-- 适用版本：PostgreSQL 18（多副本共享持久化）
-- 用途说明：
--   为公司私有 Skill 平台 /v1 云端会话产品网关建立独立 schema `company_v1`
--   及其核心持久化表结构（conversations、turns、turn_events、artifacts）。
-- 隔离约定：
--   1. 所有对象均创建在独立 schema `company_v1` 内，绝不触碰 Agno 原生 schema。
--   2. 全脚本采用 IF NOT EXISTS 与幂等 COMMENT ON，可安全重复执行。
--   3. 时间字段统一存储定长 UTC ISO-8601 字符串（YYYY-MM-DDTHH:MM:SS.ffffffZ），
--      确保与开发/单测 SQLite 存储语义完全一致并支持 B-Tree 范围排序扫描。
-- =============================================================================

BEGIN;

CREATE SCHEMA IF NOT EXISTS company_v1;

COMMENT ON SCHEMA company_v1 IS '公司私有 Skill 平台 /v1 云端会话产品网关独立持久化命名空间（与底层框架元数据隔离）';

-- -----------------------------------------------------------------------------
-- 1. 会话表：conversations
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS company_v1.conversations (
    id TEXT PRIMARY KEY,
    employee_id TEXT NOT NULL,
    skill_id TEXT NOT NULL,
    skill_version TEXT NOT NULL,
    title TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    last_turn_status TEXT
);

CREATE INDEX IF NOT EXISTS idx_conversations_emp_updated
    ON company_v1.conversations (employee_id, updated_at DESC, id DESC);

COMMENT ON TABLE company_v1.conversations IS '员工云端技能会话主表';
COMMENT ON COLUMN company_v1.conversations.id IS '会话唯一标识（conv-<uuid>）';
COMMENT ON COLUMN company_v1.conversations.employee_id IS '归属员工唯一标识（按认证主体隔离查询）';
COMMENT ON COLUMN company_v1.conversations.skill_id IS '绑定的已发布技能标识';
COMMENT ON COLUMN company_v1.conversations.skill_version IS '创建会话时锁定的技能版本号';
COMMENT ON COLUMN company_v1.conversations.title IS '会话展示标题（首轮提交后可自动更新摘要）';
COMMENT ON COLUMN company_v1.conversations.updated_at IS '最近活跃时间（定长 UTC ISO-8601 字符串）';
COMMENT ON COLUMN company_v1.conversations.last_turn_status IS '最近一次轮次状态（尚无轮次时为 NULL）';

-- -----------------------------------------------------------------------------
-- 2. 轮次表：turns（含多模型策略字段与多副本执行租约字段）
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS company_v1.turns (
    id TEXT PRIMARY KEY,
    conversation_id TEXT NOT NULL REFERENCES company_v1.conversations (id) ON DELETE CASCADE,
    employee_id TEXT NOT NULL,
    status TEXT NOT NULL,
    message TEXT NOT NULL,
    inputs_json TEXT NOT NULL DEFAULT '{}',
    attachments_json TEXT NOT NULL DEFAULT '[]',
    answer TEXT,
    artifacts_json TEXT NOT NULL DEFAULT '[]',
    egress TEXT NOT NULL,
    pending_input_json TEXT,
    error_json TEXT,
    idempotency_key TEXT,
    request_fingerprint TEXT,
    model_id TEXT,
    reasoning_effort TEXT,
    owner_instance_id TEXT,
    lease_expires_at TEXT,
    created_at TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_turns_conv_created
    ON company_v1.turns (conversation_id, created_at ASC, id ASC);

CREATE UNIQUE INDEX IF NOT EXISTS idx_turns_conv_idem
    ON company_v1.turns (conversation_id, idempotency_key)
    WHERE idempotency_key IS NOT NULL;

CREATE INDEX IF NOT EXISTS idx_turns_active_lease
    ON company_v1.turns (lease_expires_at, owner_instance_id)
    WHERE status IN ('queued', 'running', 'cancel_requested');

COMMENT ON TABLE company_v1.turns IS '云端技能单轮执行记录表（支持幂等重放与多副本租约协调）';
COMMENT ON COLUMN company_v1.turns.id IS '轮次唯一标识（turn-<uuid>）';
COMMENT ON COLUMN company_v1.turns.conversation_id IS '所属会话标识（外键关联 company_v1.conversations.id）';
COMMENT ON COLUMN company_v1.turns.employee_id IS '归属员工标识（与会话归属保持一致，加速行级鉴权）';
COMMENT ON COLUMN company_v1.turns.status IS '轮次状态：queued / running / cancel_requested / awaiting_input / succeeded / failed / cancelled / timed_out';
COMMENT ON COLUMN company_v1.turns.message IS '员工自然语言输入正文';
COMMENT ON COLUMN company_v1.turns.inputs_json IS '结构化参数 JSON 对象字符串';
COMMENT ON COLUMN company_v1.turns.attachments_json IS '本轮引用的输入附件元数据列表 JSON 字符串';
COMMENT ON COLUMN company_v1.turns.answer IS '轮次最终文本结果（终态落盘）';
COMMENT ON COLUMN company_v1.turns.artifacts_json IS '本轮生成的输出产物元数据列表 JSON 字符串';
COMMENT ON COLUMN company_v1.turns.egress IS '结果外发策略（如 byok_allowed / display_only）';
COMMENT ON COLUMN company_v1.turns.pending_input_json IS '等待人工补充输入时的提示结构 JSON 字符串';
COMMENT ON COLUMN company_v1.turns.error_json IS '失败或中断时的结构化错误详情 JSON 字符串';
COMMENT ON COLUMN company_v1.turns.idempotency_key IS '客户端请求头 Idempotency-Key（同一会话内非空唯一）';
COMMENT ON COLUMN company_v1.turns.request_fingerprint IS '请求内容 SHA-256 指纹（用于校验幂等键冲突）';
COMMENT ON COLUMN company_v1.turns.model_id IS '本轮策略裁决后实际使用的平台模型标识';
COMMENT ON COLUMN company_v1.turns.reasoning_effort IS '本轮策略裁决后实际使用的思考深度档位（low / high / max）';
COMMENT ON COLUMN company_v1.turns.owner_instance_id IS '当前持有执行权的网关副本实例标识（进入终态后清空为 NULL）';
COMMENT ON COLUMN company_v1.turns.lease_expires_at IS '执行租约截止时间（定长 UTC ISO-8601 字符串，进入终态后清空为 NULL）';
COMMENT ON COLUMN company_v1.turns.created_at IS '轮次创建时间（定长 UTC ISO-8601 字符串）';
COMMENT ON INDEX company_v1.idx_turns_conv_idem IS '同会话内非空幂等键部分唯一索引，防止并发重放产生重复轮次';
COMMENT ON INDEX company_v1.idx_turns_active_lease IS '活跃轮次租约巡检部分索引，加速多副本超时回收与冷启动清理';

-- -----------------------------------------------------------------------------
-- 3. 轮次事件流表：turn_events（支持 SSE Last-Event-ID 断线续传）
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS company_v1.turn_events (
    turn_id TEXT NOT NULL REFERENCES company_v1.turns (id) ON DELETE CASCADE,
    seq BIGINT NOT NULL CHECK (seq >= 1),
    event_type TEXT NOT NULL,
    data_json TEXT NOT NULL,
    PRIMARY KEY (turn_id, seq)
);

COMMENT ON TABLE company_v1.turn_events IS '轮次 SSE 持久化事件日志表（支持跨副本 Last-Event-ID 游标重放）';
COMMENT ON COLUMN company_v1.turn_events.turn_id IS '所属轮次标识（写入前对 turns 行加 FOR UPDATE 行锁保证序号单调）';
COMMENT ON COLUMN company_v1.turn_events.seq IS '轮次内严格单调递增的事件序号（从 1 开始）';
COMMENT ON COLUMN company_v1.turn_events.event_type IS 'SSE 事件类型（stage / delta / terminal 等）';
COMMENT ON COLUMN company_v1.turn_events.data_json IS '事件载荷 JSON 字符串';

-- -----------------------------------------------------------------------------
-- 4. 附件与产物元数据表：artifacts（实体文件存放在共享持久卷）
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS company_v1.artifacts (
    id TEXT PRIMARY KEY,
    employee_id TEXT NOT NULL,
    filename TEXT NOT NULL,
    mime_type TEXT NOT NULL,
    bytes BIGINT NOT NULL CHECK (bytes >= 0),
    version INTEGER NOT NULL DEFAULT 1 CHECK (version >= 1),
    egress TEXT NOT NULL,
    storage_path TEXT NOT NULL,
    created_at TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_artifacts_emp_created
    ON company_v1.artifacts (employee_id, created_at DESC);

COMMENT ON TABLE company_v1.artifacts IS '上传附件与技能输出产物元数据表（文件内容存储在多副本共享卷）';
COMMENT ON COLUMN company_v1.artifacts.id IS '产物唯一标识（前缀 + 随机十六进制，如 att-<hex>）';
COMMENT ON COLUMN company_v1.artifacts.employee_id IS '归属员工标识（用于下载鉴权隔离）';
COMMENT ON COLUMN company_v1.artifacts.filename IS '净化后的安全展示文件名';
COMMENT ON COLUMN company_v1.artifacts.mime_type IS '产物 MIME 类型';
COMMENT ON COLUMN company_v1.artifacts.bytes IS '产物字节大小（非负整数）';
COMMENT ON COLUMN company_v1.artifacts.version IS '产物版本号（从 1 开始）';
COMMENT ON COLUMN company_v1.artifacts.egress IS '产物外发策略';
COMMENT ON COLUMN company_v1.artifacts.storage_path IS '共享存储卷上的落盘绝对路径';
COMMENT ON COLUMN company_v1.artifacts.created_at IS '产物落盘时间（定长 UTC ISO-8601 字符串）';

COMMIT;
