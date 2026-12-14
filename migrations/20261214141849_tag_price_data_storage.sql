CREATE TABLE IF NOT EXISTS tag_price_index (
    bucket     INTEGER NOT NULL,   -- start of the 12 minute window, ms
    item_type  TEXT    NOT NULL,
    lan        TEXT    NOT NULL,
    tag        TEXT    NOT NULL,
    state      TEXT    NOT NULL,
    e5         TEXT    NOT NULL,
    identifier TEXT    NOT NULL,
    sender     TEXT    NOT NULL,
    amounts    TEXT    NOT NULL,   -- JSON
    e5_id      TEXT    NOT NULL,
    other_tags TEXT    NOT NULL,   -- JSON array
    PRIMARY KEY (bucket, item_type, lan, tag, state, e5, identifier)
) WITHOUT ROWID;

CREATE INDEX IF NOT EXISTS idx_tag_price_lookup
    ON tag_price_index (item_type, lan, tag, bucket);
