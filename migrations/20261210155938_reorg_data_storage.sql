CREATE TABLE IF NOT EXISTS reorg_data (
    e5 TEXT NOT NULL,
    last_valid_block INTEGER NOT NULL,
    last_valid_block_timestamp INTEGER NOT NULL,
    affected_blocks INTEGER NOT NULL,
    timestamp INTEGER NOT NULL DEFAULT (unixepoch()),
);
