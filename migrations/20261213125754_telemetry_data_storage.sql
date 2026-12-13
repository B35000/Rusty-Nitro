CREATE TABLE IF NOT EXISTS telemetry (
    timestamp        INTEGER PRIMARY KEY,  -- unix ms, replaces data['memory_stats'][now]
    consumed_disk_mb INTEGER NOT NULL,
    total_disk_mb    INTEGER NOT NULL,
    process_rss      INTEGER NOT NULL,     -- bytes
    process_virtual  INTEGER NOT NULL,
    free_ram         INTEGER NOT NULL,
    total_ram        INTEGER NOT NULL,
    process_cpu      REAL    NOT NULL,     -- % of one core, can exceed 100
    system_cpu       REAL    NOT NULL,     -- % of all cores
    load_1           REAL    NOT NULL,
    net_received     INTEGER NOT NULL,     -- cumulative bytes, whole machine
    net_sent         INTEGER NOT NULL,
    db_size          INTEGER NOT NULL,     -- bytes
    tokio_tasks      INTEGER NOT NULL,
    db_connections   INTEGER NOT NULL
);
