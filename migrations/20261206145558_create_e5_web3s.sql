CREATE TABLE e5_web3s (
    e5     TEXT    NOT NULL,
    position INTEGER NOT NULL,
    link  TEXT    NOT NULL,
    PRIMARY KEY (e5, link)
);

INSERT INTO e5_web3s (e5, position, link) VALUES
    ('E25', 0, 'https://rpc.classix.dev'),
    ('E25', 1, 'https://rpc.etcmc.xyz'),
    ('E25', 2, 'https://geth-at.etc-network.info'),

    ('E35', 0, 'https://rpc.classix.dev'),
    ('E35', 1, 'https://rpc.etcmc.xyz'),
    ('E35', 2, 'https://geth-at.etc-network.info');
