-- ================================
-- BingX 標準合約交易紀錄 schema
-- ================================

-- 交易訂單紀錄
CREATE TABLE IF NOT EXISTS orders (
    exchange_code   VARCHAR(32) NOT NULL,
    account_label   VARCHAR(32) NOT NULL,
    order_id        VARCHAR(64) NOT NULL,
    symbol          VARCHAR(32) NOT NULL,
    side            VARCHAR(8),         -- buy/sell
    type            VARCHAR(32),        -- limit/market 等
    status          VARCHAR(32),        -- NEW/FILLED/CANCELED 等
    price           DECIMAL(36,18),
    amount          DECIMAL(36,18),     -- 下單數量
    filled          DECIMAL(36,18),     -- 已成交數量
    cost            DECIMAL(36,18),     -- 成交金額
    fee             DECIMAL(36,18),
    fee_currency    VARCHAR(16),
    created_ts      BIGINT NOT NULL,    -- 建立時間 (ms)
    updated_ts      BIGINT NOT NULL,    -- 更新時間 (ms)
    PRIMARY KEY (exchange_code, account_label, order_id, symbol),
    KEY idx_symbol_created (symbol, created_ts),
    KEY idx_status (status)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

-- 持倉紀錄（快照）
CREATE TABLE IF NOT EXISTS positions (
    exchange_code   VARCHAR(32) NOT NULL,
    account_label   VARCHAR(32) NOT NULL,
    symbol          VARCHAR(32) NOT NULL,
    side            VARCHAR(8),          -- long/short
    contracts       DECIMAL(36,18),
    entry_price     DECIMAL(36,18),
    leverage        DECIMAL(18,8),
    unrealized_pnl  DECIMAL(36,18),
    margin          DECIMAL(36,18),
    timestamp       BIGINT NOT NULL,
    PRIMARY KEY (exchange_code, account_label, symbol, side)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

-- ETL 狀態（儲存游標）
CREATE TABLE IF NOT EXISTS etl_state (
    exchange_code   VARCHAR(32) NOT NULL,
    account_label   VARCHAR(32) NOT NULL,
    stream          VARCHAR(128) NOT NULL,
    last_since      BIGINT NOT NULL,
    PRIMARY KEY (exchange_code, account_label, stream)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

-- 交易對清單
CREATE TABLE IF NOT EXISTS symbols (
    exchange_code   VARCHAR(32) NOT NULL,
    account_label   VARCHAR(32) NOT NULL,
    symbol          VARCHAR(32) NOT NULL,
    type            VARCHAR(32),         -- standard/perpetual 等
    PRIMARY KEY (exchange_code, account_label, symbol)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
