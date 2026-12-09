CREATE TABLE IF NOT EXISTS trend_data (
    e5 TEXT NOT NULL,
    trend_type TEXT NOT NULL,
    item_type TEXT NOT NULL,
    language TEXT NOT NULL,
    tag TEXT NOT NULL,
    state TEXT NOT NULL,
    object_id INTEGER NOT NULL,
    timestamp INTEGER NOT NULL DEFAULT (unixepoch()),
    UNIQUE (e5, trend_type, item_type, language, tag, object_id)
);

CREATE INDEX IF NOT EXISTS idx_trend_tag
    ON trend_data (e5, tag, object_id);
