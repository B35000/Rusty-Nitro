CREATE TABLE IF NOT EXISTS indexer_links (
    e5            TEXT NOT NULL,
    indexer_id    TEXT NOT NULL,
    indexer_owner TEXT NOT NULL,
    indexer_link  TEXT NOT NULL,
    PRIMARY KEY (e5, indexer_id)
);

CREATE INDEX IF NOT EXISTS idx_indexer_links_indexer_id_link ON indexer_links (e5, indexer_id, indexer_link);
