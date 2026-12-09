CREATE TABLE IF NOT EXISTS ecid_data (
    cid TEXT PRIMARY KEY,
    raw TEXT NOT NULL,
    loaded_at INTEGER NOT NULL DEFAULT (unixepoch())
);