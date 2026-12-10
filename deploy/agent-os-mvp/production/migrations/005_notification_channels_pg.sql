-- =============================================================================
-- 迁移脚本：005_notification_channels_pg.sql
-- 适用版本：PostgreSQL 18（多副本共享持久化）
-- 用途说明：
--   在 company_v1 schema 下创建员工级全局通知渠道表 notification_channels，
--   采用自然主键 (employee_id, channel_type) 按租户/员工严格隔离持久化飞书自定义
--   群机器人的加密 Webhook 地址与签名校验密钥（Secret），供平台所有技能日常与定时
--   任务通用投递。
-- =============================================================================

BEGIN;

CREATE TABLE IF NOT EXISTS company_v1.notification_channels (
    employee_id TEXT NOT NULL,
    channel_type TEXT NOT NULL,
    enabled INTEGER NOT NULL DEFAULT 1,
    name TEXT NOT NULL DEFAULT '',
    webhook_url_enc TEXT NOT NULL,
    webhook_secret_enc TEXT NOT NULL,
    webhook_masked TEXT NOT NULL,
    last_tested_at TEXT,
    last_test_status TEXT,
    last_test_message TEXT,
    updated_at TEXT NOT NULL,
    PRIMARY KEY (employee_id, channel_type)
);

COMMENT ON TABLE company_v1.notification_channels IS '员工级全局告警与通知渠道配置表（按租户与员工复合 ID 隔离，密文存储凭据）';
COMMENT ON COLUMN company_v1.notification_channels.employee_id IS '归属租户与员工复合标识（如 t1:u88）';
COMMENT ON COLUMN company_v1.notification_channels.channel_type IS '通知渠道类型（如 feishu）';
COMMENT ON COLUMN company_v1.notification_channels.enabled IS '渠道启用开关（1=启用，0=暂停）';
COMMENT ON COLUMN company_v1.notification_channels.name IS '员工自定义的告警群备注名称';
COMMENT ON COLUMN company_v1.notification_channels.webhook_url_enc IS '对称加密封装的飞书群机器人 Webhook 地址';
COMMENT ON COLUMN company_v1.notification_channels.webhook_secret_enc IS '对称加密封装的飞书群机器人 HMAC-SHA256 签名校验密钥';
COMMENT ON COLUMN company_v1.notification_channels.webhook_masked IS '仅保留末尾 4 位摘要的脱敏 Webhook 展示串';
COMMENT ON COLUMN company_v1.notification_channels.last_tested_at IS '最近一次连通性测试卡片发送时间（UTC ISO-8601）';
COMMENT ON COLUMN company_v1.notification_channels.last_test_status IS '最近一次连通性测试结果（ok / failed）';
COMMENT ON COLUMN company_v1.notification_channels.last_test_message IS '最近一次连通性测试脱敏说明';
COMMENT ON COLUMN company_v1.notification_channels.updated_at IS '配置最后更新时间（UTC ISO-8601）';

COMMIT;
