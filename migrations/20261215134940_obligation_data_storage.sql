CREATE TABLE IF NOT EXISTS user_obligation_records (
    bucket                       INTEGER NOT NULL,
    e5                           TEXT    NOT NULL,
    contract                     TEXT    NOT NULL,
    obligation_fulfiller_address TEXT    NOT NULL,
    identifier                   TEXT    NOT NULL,
    id                           TEXT    NOT NULL,
    hard_id                      TEXT    NOT NULL,
    obligation_fulfiller         TEXT    NOT NULL,
    promises                     TEXT    NOT NULL,  -- JSON
    time                         INTEGER NOT NULL,
    city                         TEXT    NOT NULL,
    region                       TEXT    NOT NULL,
    PRIMARY KEY (bucket, e5, contract, obligation_fulfiller_address, identifier)
) WITHOUT ROWID;
