CREATE TABLE event_logs (
    id BIGSERIAL PRIMARY KEY,
    p1 TEXT NOT NULL,
    p2 TEXT NOT NULL,
    p3 TEXT NOT NULL,
    p4 TEXT NOT NULL,
    p5 TEXT NOT NULL,
    p6 TEXT NOT NULL,
    p7 TEXT NOT NULL,
    p8 TEXT NOT NULL,
    p9 TEXT NOT NULL,
    p10 TEXT NOT NULL,
    p11 TEXT NOT NULL,
    block_number INTEGER NOT NULL,
    block_timestamp INTEGER NOT NULL,
    event_name TEXT NOT NULL,
    contract_name TEXT NOT NULL,
    addresses TEXT NOT NULL DEFAULT '[]',
    e5 TEXT NOT NULL,
    tx_hash INTEGER NOT NULL,
    log_index INTEGER NOT NULL,
    UNIQUE (tx_hash, log_index)
);

CREATE INDEX IF NOT EXISTS idx_event_logs_e5_block ON event_logs (e5, block_number, event_name, contract_name);
