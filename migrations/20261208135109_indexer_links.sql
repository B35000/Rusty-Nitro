CREATE TABLE IF NOT EXISTS indexer_links (
    e5            TEXT NOT NULL,
    indexer_id    TEXT NOT NULL,
    indexer_owner TEXT NOT NULL,
    indexer_link  TEXT NOT NULL,
    PRIMARY KEY (e5, indexer_id)
);
