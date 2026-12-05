CREATE TABLE IF NOT EXISTS accounts (
    org_id        INTEGER NOT NULL,
    id            INTEGER NOT NULL,
    balance_cents INTEGER NOT NULL CHECK (balance_cents >= 0),
    status        TEXT    NOT NULL DEFAULT 'active', -- or 'frozen'
    PRIMARY KEY (org_id, id)
);

-- One row per movement of money.
CREATE TABLE IF NOT EXISTS transfers (
    idempotency_key TEXT    PRIMARY KEY,
    org_id          INTEGER NOT NULL,
    sender_id       INTEGER NOT NULL,
    receiver_id     INTEGER NOT NULL,
    amount_cents    INTEGER NOT NULL
);

-- Transfers refused for lack of funds.
CREATE TABLE IF NOT EXISTS rejections (
    idempotency_key TEXT    NOT NULL,
    org_id          INTEGER NOT NULL,
    account_id      INTEGER NOT NULL,
    amount_cents    INTEGER NOT NULL
);
