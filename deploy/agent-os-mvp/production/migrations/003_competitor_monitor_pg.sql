-- =============================================================================
-- 迁移脚本：003_competitor_monitor_pg.sql
-- 适用版本：PostgreSQL 18（复用现有 PG 实例，独立 Schema 最小权限隔离）
-- 用途说明：
--   为私有技能 `amazon-competitor-monitor` 创建紧凑型竞品监控表：
--     公共市场行情（全公司按站点+ASIN+自然日去重共享，省存储且省第三方 API 额度）：
--       1. `competitor_monitor.asin_catalog`         （冷表：静态商品档案）
--       2. `competitor_monitor.asin_daily_snapshots` （热表：紧凑日快照，无原始 JSON）
--     员工私有监控（严格按 employee_id 隔离，互不可见关注清单与自有映射）：
--       3. `competitor_monitor.monitor_projects`     （监控分组）
--       4. `competitor_monitor.monitor_targets`      （关注目标与自有/竞品角色）
--       5. `competitor_monitor.monitor_events`       （异动告警记录）
--       6. `competitor_monitor.sync_runs`            （采集与额度审计流水）
-- 安全与隔离约定：
--   1. 所有对象均在独立 schema `competitor_monitor` 内，绝不触碰 `agentos` 与 `company_v1`。
--   2. 全脚本采用 IF NOT EXISTS 与幂等 COMMENT ON，可安全重复执行。
--   3. 生产建议为技能创建最小权限账号（仅授予 competitor_monitor 的 USAGE 及表/序列读写权限）：
--        CREATE ROLE competitor_monitor_app LOGIN PASSWORD '<CHANGE_ME>';
--        REVOKE ALL ON SCHEMA public FROM competitor_monitor_app;
--        GRANT USAGE ON SCHEMA competitor_monitor TO competitor_monitor_app;
--        GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA competitor_monitor TO competitor_monitor_app;
--        GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA competitor_monitor TO competitor_monitor_app;
--      然后将该账号连接串写入 config/prod.json 的 secrets.COMPETITOR_DB_URL。
-- =============================================================================

BEGIN;

CREATE SCHEMA IF NOT EXISTS competitor_monitor;

COMMENT ON SCHEMA competitor_monitor IS '亚马逊竞品监控私有技能独立持久化命名空间（与 agentos / company_v1 隔离）';

-- -----------------------------------------------------------------------------
-- 1. 公共商品静态档案表（冷表）：asin_catalog
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS competitor_monitor.asin_catalog (
    marketplace TEXT NOT NULL,
    asin TEXT NOT NULL,
    parent_asin TEXT,
    brand TEXT,
    title TEXT,
    category_path TEXT,
    node_id TEXT,
    available_date TEXT,
    image_url TEXT,
    last_title_hash CHAR(12),
    last_features_hash CHAR(12),
    last_variations_hash CHAR(12),
    last_source TEXT,
    last_synced_at TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (marketplace, asin)
);

COMMENT ON TABLE competitor_monitor.asin_catalog IS '亚马逊公开商品静态档案冷表（全公司按站点+ASIN 共享去重，避免每日快照重复存长文本）';
COMMENT ON COLUMN competitor_monitor.asin_catalog.marketplace IS '亚马逊站点代码（US / UK / DE / JP / CA / FR / IT / ES / IN）';
COMMENT ON COLUMN competitor_monitor.asin_catalog.asin IS '亚马逊 10 位商品 ASIN（大写标准化）';
COMMENT ON COLUMN competitor_monitor.asin_catalog.parent_asin IS '父体 ASIN（无变体或未返回时为 NULL）';
COMMENT ON COLUMN competitor_monitor.asin_catalog.brand IS '商品品牌名（截断至 64 字符）';
COMMENT ON COLUMN competitor_monitor.asin_catalog.title IS '最新商品标题（截断至 240 字符）';
COMMENT ON COLUMN competitor_monitor.asin_catalog.category_path IS '商品所属类目路径（截断至 180 字符）';
COMMENT ON COLUMN competitor_monitor.asin_catalog.node_id IS '亚马逊类目节点 ID（Browse Node ID）';
COMMENT ON COLUMN competitor_monitor.asin_catalog.available_date IS '商品上架日期（YYYY-MM-DD）';
COMMENT ON COLUMN competitor_monitor.asin_catalog.image_url IS '商品主图链接（截断至 200 字符）';
COMMENT ON COLUMN competitor_monitor.asin_catalog.last_title_hash IS '最近一次采集的标题 12 位 SHA-256 摘要（用于无原文对比改文案）';
COMMENT ON COLUMN competitor_monitor.asin_catalog.last_features_hash IS '最近一次采集的五点描述 12 位 SHA-256 摘要';
COMMENT ON COLUMN competitor_monitor.asin_catalog.last_variations_hash IS '最近一次采集的变体 ASIN 集合 12 位 SHA-256 摘要';
COMMENT ON COLUMN competitor_monitor.asin_catalog.last_source IS '最近一次更新该档案的第三方数据源（sellersprite / sorftime）';
COMMENT ON COLUMN competitor_monitor.asin_catalog.last_synced_at IS '最近一次同步成功时间（UTC 带时区时间戳）';
COMMENT ON COLUMN competitor_monitor.asin_catalog.created_at IS '档案首次入库时间（UTC 带时区时间戳）';

-- -----------------------------------------------------------------------------
-- 2. 公共商品每日紧凑快照表（热表）：asin_daily_snapshots
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS competitor_monitor.asin_daily_snapshots (
    marketplace TEXT NOT NULL,
    asin TEXT NOT NULL,
    snap_date DATE NOT NULL,
    price_cents INTEGER,
    coupon_final_cents INTEGER,
    prime_cents INTEGER,
    coupon_label TEXT,
    bsr_rank INTEGER,
    sub_bsr_rank INTEGER,
    est_units_30d INTEGER,
    est_revenue_cents BIGINT,
    parent_units_30d INTEGER,
    rating_x10 SMALLINT,
    ratings_count INTEGER,
    reviews_count INTEGER,
    variant_ratings INTEGER,
    seller_count SMALLINT,
    fulfillment TEXT,
    buybox_seller_id TEXT,
    buybox_seller_name TEXT,
    lqs SMALLINT,
    variation_count SMALLINT,
    badge_flags SMALLINT NOT NULL DEFAULT 0,
    kw_total INTEGER,
    kw_organic INTEGER,
    kw_ad INTEGER,
    title_hash CHAR(12),
    features_hash CHAR(12),
    variations_hash CHAR(12),
    data_source TEXT NOT NULL,
    fetched_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (marketplace, asin, snap_date)
);

CREATE INDEX IF NOT EXISTS idx_cm_snapshots_date
    ON competitor_monitor.asin_daily_snapshots (snap_date);

COMMENT ON TABLE competitor_monitor.asin_daily_snapshots IS '亚马逊公开商品每日紧凑行情快照热表（按站点+ASIN+自然日全公司去重，不落原始大 JSON，默认保留 365 天）';
COMMENT ON COLUMN competitor_monitor.asin_daily_snapshots.marketplace IS '亚马逊站点代码（US / UK / DE / JP 等）';
COMMENT ON COLUMN competitor_monitor.asin_daily_snapshots.asin IS '亚马逊 10 位商品 ASIN';
COMMENT ON COLUMN competitor_monitor.asin_daily_snapshots.snap_date IS '快照所属北京时间自然日（YYYY-MM-DD）';
COMMENT ON COLUMN competitor_monitor.asin_daily_snapshots.price_cents IS '商品页面标价（整型最小货币单位，如美分 2999 = $29.99；精确无浮点误差）';
COMMENT ON COLUMN competitor_monitor.asin_daily_snapshots.coupon_final_cents IS '叠加 Coupon 后的估算到手价（整型最小货币单位，无券时为 NULL）';
COMMENT ON COLUMN competitor_monitor.asin_daily_snapshots.prime_cents IS 'Prime 会员专享价（整型最小货币单位，无专享价时为 NULL）';
COMMENT ON COLUMN competitor_monitor.asin_daily_snapshots.coupon_label IS '页面优惠券文案标签（如 10% / $5 off，最多 24 字符）';
COMMENT ON COLUMN competitor_monitor.asin_daily_snapshots.bsr_rank IS '大类 BSR 畅销排名（数值越小排名越靠前）';
COMMENT ON COLUMN competitor_monitor.asin_daily_snapshots.sub_bsr_rank IS '小类 BSR 细分排名';
COMMENT ON COLUMN competitor_monitor.asin_daily_snapshots.est_units_30d IS '近 30 天估算子体月销量（件）';
COMMENT ON COLUMN competitor_monitor.asin_daily_snapshots.est_revenue_cents IS '近 30 天估算销售额（BIGINT 最小货币单位，防止头部大卖溢出）';
COMMENT ON COLUMN competitor_monitor.asin_daily_snapshots.parent_units_30d IS '近 30 天估算父体总月销量（件）';
COMMENT ON COLUMN competitor_monitor.asin_daily_snapshots.rating_x10 IS '商品综合星级 × 10（SMALLINT，例如 46 表示 4.6 星）';
COMMENT ON COLUMN competitor_monitor.asin_daily_snapshots.ratings_count IS '商品总 Rating 评分数';
COMMENT ON COLUMN competitor_monitor.asin_daily_snapshots.reviews_count IS '商品带文字 Review 评论数';
COMMENT ON COLUMN competitor_monitor.asin_daily_snapshots.variant_ratings IS '当前子变体归属评分数';
COMMENT ON COLUMN competitor_monitor.asin_daily_snapshots.seller_count IS '当前在售卖家数量（跟卖监测）';
COMMENT ON COLUMN competitor_monitor.asin_daily_snapshots.fulfillment IS 'BuyBox 履约方式（FBA / FBM / AMZ）';
COMMENT ON COLUMN competitor_monitor.asin_daily_snapshots.buybox_seller_id IS '当前持有 BuyBox 黄金购物车的卖家 ID';
COMMENT ON COLUMN competitor_monitor.asin_daily_snapshots.buybox_seller_name IS '当前持有 BuyBox 黄金购物车的店铺名称';
COMMENT ON COLUMN competitor_monitor.asin_daily_snapshots.lqs IS 'Listing 质量分（0–100）';
COMMENT ON COLUMN competitor_monitor.asin_daily_snapshots.variation_count IS '父体下子变体数量';
COMMENT ON COLUMN competitor_monitor.asin_daily_snapshots.badge_flags IS '5-bit 徽章与内容资产位掩码：bit0=BestSeller(1), bit1=AmazonChoice(2), bit2=NewRelease(4), bit3=A+/EBC(8), bit4=Video(16)';
COMMENT ON COLUMN competitor_monitor.asin_daily_snapshots.kw_total IS '反查有效流量关键词总数';
COMMENT ON COLUMN competitor_monitor.asin_daily_snapshots.kw_organic IS '自然搜索流量关键词数';
COMMENT ON COLUMN competitor_monitor.asin_daily_snapshots.kw_ad IS '广告投放流量关键词数';
COMMENT ON COLUMN competitor_monitor.asin_daily_snapshots.title_hash IS '当日标题 12 位 SHA-256 摘要（与前日比对即可判定是否修改标题）';
COMMENT ON COLUMN competitor_monitor.asin_daily_snapshots.features_hash IS '当日五点描述 12 位 SHA-256 摘要';
COMMENT ON COLUMN competitor_monitor.asin_daily_snapshots.variations_hash IS '当日变体集合 12 位 SHA-256 摘要';
COMMENT ON COLUMN competitor_monitor.asin_daily_snapshots.data_source IS '本次快照采集来源（sellersprite / sorftime）';
COMMENT ON COLUMN competitor_monitor.asin_daily_snapshots.fetched_at IS '快照拉取落库时间（UTC 带时区时间戳）';

COMMENT ON INDEX competitor_monitor.idx_cm_snapshots_date IS '支撑按日统计及 365 天过期快照批量清理的日期索引';

-- -----------------------------------------------------------------------------
-- 3. 员工私有监控分组表：monitor_projects
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS competitor_monitor.monitor_projects (
    id BIGSERIAL PRIMARY KEY,
    employee_id TEXT NOT NULL,
    project_key TEXT NOT NULL,
    name TEXT NOT NULL,
    marketplace TEXT NOT NULL,
    preferred_source TEXT NOT NULL DEFAULT 'auto',
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (employee_id, project_key, marketplace)
);

CREATE INDEX IF NOT EXISTS idx_cm_projects_emp
    ON competitor_monitor.monitor_projects (employee_id, updated_at DESC);

COMMENT ON TABLE competitor_monitor.monitor_projects IS '员工私有竞品监控分组表（按 employee_id 严格隔离）';
COMMENT ON COLUMN competitor_monitor.monitor_projects.id IS '监控分组自增主键';
COMMENT ON COLUMN competitor_monitor.monitor_projects.employee_id IS '归属员工唯一标识（格式 t{tenant_id}:u{user_id} 或默认标识）';
COMMENT ON COLUMN competitor_monitor.monitor_projects.project_key IS '分组标准化唯一键（由分组名规范化生成，默认 default）';
COMMENT ON COLUMN competitor_monitor.monitor_projects.name IS '员工可见分组展示名（如 默认监控组 / 台灯主力组）';
COMMENT ON COLUMN competitor_monitor.monitor_projects.marketplace IS '该监控分组绑定的亚马逊站点代码';
COMMENT ON COLUMN competitor_monitor.monitor_projects.preferred_source IS '该分组默认采集数据源（auto / sellersprite / sorftime）';
COMMENT ON COLUMN competitor_monitor.monitor_projects.created_at IS '分组创建时间（UTC 带时区时间戳）';
COMMENT ON COLUMN competitor_monitor.monitor_projects.updated_at IS '分组最近同步或修改时间（UTC 带时区时间戳）';

COMMENT ON INDEX competitor_monitor.idx_cm_projects_emp IS '按员工倒序查询自有监控分组列表的索引';

-- -----------------------------------------------------------------------------
-- 4. 员工私有监控目标表：monitor_targets
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS competitor_monitor.monitor_targets (
    id BIGSERIAL PRIMARY KEY,
    project_id BIGINT NOT NULL REFERENCES competitor_monitor.monitor_projects (id) ON DELETE CASCADE,
    marketplace TEXT NOT NULL,
    asin TEXT NOT NULL,
    role TEXT NOT NULL DEFAULT 'competitor',
    active BOOLEAN NOT NULL DEFAULT TRUE,
    note TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (project_id, asin)
);

CREATE INDEX IF NOT EXISTS idx_cm_targets_project
    ON competitor_monitor.monitor_targets (project_id, active, id);

CREATE INDEX IF NOT EXISTS idx_cm_targets_mp_asin
    ON competitor_monitor.monitor_targets (marketplace, asin);

COMMENT ON TABLE competitor_monitor.monitor_targets IS '员工监控分组下的关注目标清单表（记录关注哪些 ASIN 及其自有/竞品角色，严格私有隔离）';
COMMENT ON COLUMN competitor_monitor.monitor_targets.id IS '监控目标自增主键';
COMMENT ON COLUMN competitor_monitor.monitor_targets.project_id IS '所属监控分组 ID（外键级联删除）';
COMMENT ON COLUMN competitor_monitor.monitor_targets.marketplace IS '亚马逊站点代码（冗余存储便于直接关联公共行情表）';
COMMENT ON COLUMN competitor_monitor.monitor_targets.asin IS '关注的亚马逊 10 位商品 ASIN';
COMMENT ON COLUMN competitor_monitor.monitor_targets.role IS '商品角色：own（自有对标品）/ competitor（竞品）';
COMMENT ON COLUMN competitor_monitor.monitor_targets.active IS '是否处于活跃监控状态（FALSE 表示暂停巡检但保留历史趋势）';
COMMENT ON COLUMN competitor_monitor.monitor_targets.note IS '员工为该 ASIN 填写的业务备注（最多 120 字符）';
COMMENT ON COLUMN competitor_monitor.monitor_targets.created_at IS '加入监控清单的时间（UTC 带时区时间戳）';

COMMENT ON INDEX competitor_monitor.idx_cm_targets_project IS '按分组读取活跃监控清单的复合索引';
COMMENT ON INDEX competitor_monitor.idx_cm_targets_mp_asin IS '关联公共档案与日快照表的站点+ASIN 索引';

-- -----------------------------------------------------------------------------
-- 5. 员工私有异动事件表：monitor_events
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS competitor_monitor.monitor_events (
    id BIGSERIAL PRIMARY KEY,
    target_id BIGINT NOT NULL REFERENCES competitor_monitor.monitor_targets (id) ON DELETE CASCADE,
    snap_date DATE NOT NULL,
    event_type TEXT NOT NULL,
    severity TEXT NOT NULL,
    direction TEXT NOT NULL,
    metric_key TEXT NOT NULL,
    old_val TEXT,
    new_val TEXT,
    delta_pct DOUBLE PRECISION,
    summary TEXT NOT NULL,
    data_source TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (target_id, snap_date, event_type)
);

CREATE INDEX IF NOT EXISTS idx_cm_events_date
    ON competitor_monitor.monitor_events (snap_date);

CREATE INDEX IF NOT EXISTS idx_cm_events_target
    ON competitor_monitor.monitor_events (target_id, snap_date DESC);

COMMENT ON TABLE competitor_monitor.monitor_events IS '按员工监控目标独立计算的每日核心指标异动事件表（同日同类型幂等覆盖）';
COMMENT ON COLUMN competitor_monitor.monitor_events.id IS '异动事件自增主键';
COMMENT ON COLUMN competitor_monitor.monitor_events.target_id IS '关联的员工监控目标 ID（外键级联删除）';
COMMENT ON COLUMN competitor_monitor.monitor_events.snap_date IS '异动发生日期（北京时间自然日）';
COMMENT ON COLUMN competitor_monitor.monitor_events.event_type IS '异动类型编码（如 price_drop / bsr_surge / buybox_change / badge_change 等）';
COMMENT ON COLUMN competitor_monitor.monitor_events.severity IS '风险/重要级别：high / medium / low';
COMMENT ON COLUMN competitor_monitor.monitor_events.direction IS '变动方向：up / down / changed / init';
COMMENT ON COLUMN competitor_monitor.monitor_events.metric_key IS '触发异动的指标字段名（如 price / bsr_rank / rating / kw_total）';
COMMENT ON COLUMN competitor_monitor.monitor_events.old_val IS '上次快照的指标旧值（字符串表示，首次建档为 NULL）';
COMMENT ON COLUMN competitor_monitor.monitor_events.new_val IS '本次快照的指标新值（字符串表示）';
COMMENT ON COLUMN competitor_monitor.monitor_events.delta_pct IS '相对变动百分比（如 -14.29 表示下降 14.29%，非数值型变动为 NULL）';
COMMENT ON COLUMN competitor_monitor.monitor_events.summary IS '面向业务人员的中文异动摘要说明（最多 240 字符）';
COMMENT ON COLUMN competitor_monitor.monitor_events.data_source IS '检出该异动时使用的数据源（sellersprite / sorftime）';
COMMENT ON COLUMN competitor_monitor.monitor_events.created_at IS '事件写入时间（UTC 带时区时间戳）';

COMMENT ON INDEX competitor_monitor.idx_cm_events_date IS '按日期清理超期异动记录的索引';
COMMENT ON INDEX competitor_monitor.idx_cm_events_target IS '按监控目标倒序检索近期异动的索引';

-- -----------------------------------------------------------------------------
-- 6. 采集与额度审计流水表：sync_runs
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS competitor_monitor.sync_runs (
    id BIGSERIAL PRIMARY KEY,
    project_id BIGINT REFERENCES competitor_monitor.monitor_projects (id) ON DELETE SET NULL,
    employee_id TEXT NOT NULL,
    data_source TEXT NOT NULL,
    action TEXT NOT NULL,
    asin_count INTEGER NOT NULL DEFAULT 0,
    api_calls INTEGER NOT NULL DEFAULT 0,
    cache_hits INTEGER NOT NULL DEFAULT 0,
    quota_remaining INTEGER,
    status TEXT NOT NULL,
    note TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_cm_sync_runs_emp
    ON competitor_monitor.sync_runs (employee_id, created_at DESC);

COMMENT ON TABLE competitor_monitor.sync_runs IS '竞品监控每次同步/发现操作的接口消耗与共享缓存命中审计表';
COMMENT ON COLUMN competitor_monitor.sync_runs.id IS '审计流水自增主键';
COMMENT ON COLUMN competitor_monitor.sync_runs.project_id IS '关联的监控分组 ID（分组删除后置 NULL 保留审计）';
COMMENT ON COLUMN competitor_monitor.sync_runs.employee_id IS '发起操作的员工唯一标识';
COMMENT ON COLUMN competitor_monitor.sync_runs.data_source IS '本次执行实际生效的数据源（sellersprite / sorftime / auto）';
COMMENT ON COLUMN competitor_monitor.sync_runs.action IS '执行动作类型（sync / discover_competitors）';
COMMENT ON COLUMN competitor_monitor.sync_runs.asin_count IS '本次覆盖的目标 ASIN 总数';
COMMENT ON COLUMN competitor_monitor.sync_runs.api_calls IS '本次实际向上游第三方发起的 API 调用次数';
COMMENT ON COLUMN competitor_monitor.sync_runs.cache_hits IS '本次直接复用当日公共快照的命中次数（零外部接口消耗）';
COMMENT ON COLUMN competitor_monitor.sync_runs.quota_remaining IS '本次上游返回的实时剩余额度（不支持余额回报的数据源为 NULL）';
COMMENT ON COLUMN competitor_monitor.sync_runs.status IS '本次采集结果状态：ok / partial / failed';
COMMENT ON COLUMN competitor_monitor.sync_runs.note IS '异常汇总或补充说明（脱敏，最多 200 字符）';
COMMENT ON COLUMN competitor_monitor.sync_runs.created_at IS '执行记录写入时间（UTC 带时区时间戳）';

COMMENT ON INDEX competitor_monitor.idx_cm_sync_runs_emp IS '按员工倒序审计第三方接口消耗记录的索引';

COMMIT;
