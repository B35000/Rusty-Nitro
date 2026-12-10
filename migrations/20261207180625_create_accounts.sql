CREATE TABLE IF NOT EXISTS accounts (
    account_id INTEGER NOT NULL,
    address TEXT NOT NULL,
    e5 TEXT NOT NULL,
    withdraw_balance TEXT,
    last_transaction_block INTEGER,
    last_transaction_time INTEGER,
    entered_contracts_count INTEGER,
    transaction_count_data INTEGER,
    PRIMARY KEY (e5, account_id)
);

CREATE INDEX IF NOT EXISTS idx_accounts_account_id_address ON accounts (e5, account_id, address);
