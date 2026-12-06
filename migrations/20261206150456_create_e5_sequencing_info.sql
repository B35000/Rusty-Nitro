CREATE TABLE e5_sequencing_info (
    e5     TEXT    NOT NULL,
    first_block INTEGER NOT NULL,
    current_block INTEGER NOT NULL,
    iteration INTEGER NOT NULL,
    PRIMARY KEY (e5)
);

INSERT INTO e5_sequencing_info (e5, first_block, current_block, iteration) VALUES
    ('E25', 19151130, 0, 400000),
    ('E35', 24411397, 0, 400000),

