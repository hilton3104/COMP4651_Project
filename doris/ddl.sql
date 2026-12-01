-- ===========================================================================
-- COMP4651 project: Doris schema for the Online Retail pipeline
--
-- Run once (or after a schema change):
--   docker exec -i doris mysql -h 127.0.0.1 -P 9030 -u root < doris/ddl.sql
--
-- Tables:
--   retail.sales              524,873 rows  line-level cleaned sales
--   retail.returns             10,587 rows  credit notes / negative quantity
--   retail.agg_month_country      302 rows  month x country aggregate
-- ===========================================================================

CREATE DATABASE IF NOT EXISTS retail;

-- ===========================================================================
-- 1. Sales detail (one row per invoice line)
-- ===========================================================================
DROP TABLE IF EXISTS retail.sales;

CREATE TABLE retail.sales (
    `date_key`        DATE          NOT NULL COMMENT 'transaction date, partition key',
    `invoice_no`      VARCHAR(20)   NOT NULL COMMENT 'invoice number',
    `line_id`         BIGINT        NOT NULL COMMENT 'unique line id from Spark',
    `invoice_ts`      DATETIME      NOT NULL COMMENT 'UK wall-clock time, display only',
    `year_month`      VARCHAR(7)    NOT NULL COMMENT 'yyyy-MM',
    `hour`            TINYINT       NOT NULL COMMENT '0-23',
    `day_of_week`     TINYINT       NOT NULL COMMENT '1 = Monday .. 7 = Sunday',
    `day_name`        VARCHAR(3)    NOT NULL COMMENT 'Mon .. Sun',
    `stock_code`      VARCHAR(20)   NOT NULL,
    `description`     VARCHAR(200)  NULL,
    `quantity`        INT           NOT NULL COMMENT 'always > 0 in this table',
    `unit_price`      DECIMAL(10,2) NOT NULL,
    `revenue`         DECIMAL(18,2) NOT NULL COMMENT 'quantity * unit_price',
    `customer_id`     VARCHAR(20)   NULL COMMENT 'NULL = guest checkout',
    `is_guest`        BOOLEAN       NOT NULL,
    `country`         VARCHAR(60)   NOT NULL,
    `is_special_code` BOOLEAN       NOT NULL COMMENT 'postage / fees / adjustments'
) ENGINE = OLAP
DUPLICATE KEY(`date_key`, `invoice_no`, `line_id`)
COMMENT 'cleaned sales lines, 524,873 rows'
PARTITION BY RANGE(`date_key`)
(
    PARTITION p201012 VALUES [('2010-12-01'), ('2011-01-01')),
    PARTITION p201101 VALUES [('2011-01-01'), ('2011-02-01')),
    PARTITION p201102 VALUES [('2011-02-01'), ('2011-03-01')),
    PARTITION p201103 VALUES [('2011-03-01'), ('2011-04-01')),
    PARTITION p201104 VALUES [('2011-04-01'), ('2011-05-01')),
    PARTITION p201105 VALUES [('2011-05-01'), ('2011-06-01')),
    PARTITION p201106 VALUES [('2011-06-01'), ('2011-07-01')),
    PARTITION p201107 VALUES [('2011-07-01'), ('2011-08-01')),
    PARTITION p201108 VALUES [('2011-08-01'), ('2011-09-01')),
    PARTITION p201109 VALUES [('2011-09-01'), ('2011-10-01')),
    PARTITION p201110 VALUES [('2011-10-01'), ('2011-11-01')),
    PARTITION p201111 VALUES [('2011-11-01'), ('2011-12-01')),
    PARTITION p201112 VALUES [('2011-12-01'), ('2012-01-01'))
)
DISTRIBUTED BY HASH(`line_id`) BUCKETS 4
PROPERTIES (
    "replication_num" = "1"
);

-- ===========================================================================
-- 2. Returns (credit notes and negative-quantity adjustments)
--    Small table, so no partition.
-- ===========================================================================
DROP TABLE IF EXISTS retail.returns;

CREATE TABLE retail.returns (
    `date_key`     DATE          NOT NULL,
    `invoice_no`   VARCHAR(20)   NOT NULL,
    `stock_code`   VARCHAR(20)   NOT NULL,
    `description`  VARCHAR(200)  NULL,
    `quantity`     INT           NOT NULL COMMENT 'always < 0 in this table',
    `unit_price`   DECIMAL(10,2) NOT NULL,
    `invoice_ts`   DATETIME      NOT NULL,
    `customer_id`  VARCHAR(20)   NULL,
    `country`      VARCHAR(60)   NOT NULL,
    `return_value` DECIMAL(18,2) NOT NULL COMMENT 'positive amount of the return',
    `year_month`   VARCHAR(7)    NOT NULL,
    `hour`         TINYINT       NOT NULL,
    `day_of_week`  TINYINT       NOT NULL,
    `day_name`     VARCHAR(3)    NOT NULL
) ENGINE = OLAP
DUPLICATE KEY(`date_key`, `invoice_no`)
COMMENT 'returns / credit notes, 10,587 rows'
DISTRIBUTED BY HASH(`invoice_no`) BUCKETS 2
PROPERTIES (
    "replication_num" = "1"
);

-- ===========================================================================
-- 3. Month x country aggregate
--    AGGREGATE KEY + SUM: reloading the same rows would add them twice, so the
--    load script must TRUNCATE this table before every load.
-- ===========================================================================
DROP TABLE IF EXISTS retail.agg_month_country;

CREATE TABLE retail.agg_month_country (
    `year_month` VARCHAR(7)    NOT NULL,
    `country`    VARCHAR(60)   NOT NULL,
    `revenue`    DECIMAL(28,2) SUM COMMENT 'Spark sum() widens decimal to (28,2)',
    `units`      BIGINT        SUM,
    `orders`     BIGINT        SUM COMMENT 'distinct invoices in this month+country',
    `customers`  BIGINT        SUM COMMENT 'distinct customers, do NOT sum across months'
) ENGINE = OLAP
AGGREGATE KEY(`year_month`, `country`)
COMMENT 'monthly x country aggregate, 302 rows'
DISTRIBUTED BY HASH(`year_month`) BUCKETS 1
PROPERTIES (
    "replication_num" = "1"
);

-- ===========================================================================
-- 4. Date x hour x country (4,940 rows)
--    Small table, so no partition. Includes return measures; a bucket with
--    only returns has revenue = 0 but return_value > 0.
-- ===========================================================================
DROP TABLE IF EXISTS retail.agg_daily_hour_country;

CREATE TABLE retail.agg_daily_hour_country (
    `date_key`      DATE          NOT NULL,
    `year_month`    VARCHAR(7)    NOT NULL,
    `day_of_week`   TINYINT       NOT NULL,
    `day_name`      VARCHAR(3)    NOT NULL,
    `hour`          TINYINT       NOT NULL,
    `country`       VARCHAR(60)   NOT NULL,
    `revenue`       DECIMAL(18,2) SUM,
    `units`         BIGINT        SUM,
    `orders`        BIGINT        SUM COMMENT 'sum over hours can be +1: one invoice spans two hours',
    `return_value`  DECIMAL(18,2) SUM COMMENT 'positive amount of credit notes',
    `return_units`  BIGINT        SUM,
    `return_orders` BIGINT        SUM
) ENGINE = OLAP
AGGREGATE KEY(`date_key`, `year_month`, `day_of_week`, `day_name`, `hour`, `country`)
COMMENT 'date x hour x country aggregate, 4,940 rows'
DISTRIBUTED BY HASH(`date_key`) BUCKETS 4
PROPERTIES (
    "replication_num" = "1"
);

-- ===========================================================================
-- 5. Month x country x product (65,929 rows)
--    Special codes are excluded, so the total revenue of this table is
--    10,246,820.87 instead of 10,631,048.74.
-- ===========================================================================
DROP TABLE IF EXISTS retail.agg_month_country_product;

CREATE TABLE retail.agg_month_country_product (
    `year_month`  VARCHAR(7)    NOT NULL,
    `country`     VARCHAR(60)   NOT NULL,
    `stock_code`  VARCHAR(20)   NOT NULL,
    `description` VARCHAR(200)  REPLACE,
    `revenue`     DECIMAL(18,2) SUM,
    `units`       BIGINT        SUM,
    `lines`       BIGINT        SUM,
    `orders`      BIGINT        SUM COMMENT 'distinct invoices per product, not additive across products'
) ENGINE = OLAP
AGGREGATE KEY(`year_month`, `country`, `stock_code`)
COMMENT 'monthly product aggregate, special codes excluded, 65,929 rows'
DISTRIBUTED BY HASH(`stock_code`) BUCKETS 4
PROPERTIES (
    "replication_num" = "1"
);
