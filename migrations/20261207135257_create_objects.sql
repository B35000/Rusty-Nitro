CREATE TABLE IF NOT EXISTS e5_objects (
    object_id INTEGER NOT NULL,
    object_e5_id TEXT NOT NULL,
    data TEXT NOT NULL,
    e5 TEXT NOT NULL,
    is_e_token BOOLEAN,
    spend_balance TEXT,
    object_type INTEGER,
    PRIMARY KEY (e5, object_id)
);
