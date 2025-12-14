-- init_db.sql - PostgreSQL initialization script
-- Create transactions table
CREATE TABLE IF NOT EXISTS transactions (
    id SERIAL PRIMARY KEY,
    user_id INTEGER NOT NULL,
    email VARCHAR(255) NOT NULL,
    amount DECIMAL(10, 2) NOT NULL,
    transaction_date TIMESTAMP NOT NULL,
    status VARCHAR(50) NOT NULL,
    processing_date TIMESTAMP NOT NULL,
    year INTEGER,
    month INTEGER,
    day INTEGER,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Create indexes
CREATE INDEX IF NOT EXISTS idx_user_id ON transactions(user_id);
CREATE INDEX IF NOT EXISTS idx_transaction_date ON transactions(transaction_date);
CREATE INDEX IF NOT EXISTS idx_year_month ON transactions(year, month);

-- Create deletion_policy_log table
CREATE TABLE IF NOT EXISTS deletion_policy_log (
    id SERIAL PRIMARY KEY,
    policy_name VARCHAR(255) NOT NULL,
    deleted_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    deleted_count INTEGER,
    policy_description TEXT,
    records_before INTEGER,
    records_after INTEGER
);

CREATE INDEX IF NOT EXISTS idx_deleted_at ON deletion_policy_log(deleted_at);