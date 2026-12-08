CREATE TABLE IF NOT EXISTS boot_data (
    entry_value TEXT NOT NULL,
    entry_id TEXT NOT NULL,
    e5 TEXT NOT NULL,
    PRIMARY KEY (e5, entry_id)
);
