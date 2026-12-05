CREATE TABLE IF NOT EXISTS accounts (
    org_id        INTEGER NOT NULL,
    id            INTEGER NOT NULL,
    balance_cents INTEGER NOT NULL CHECK (balance_cents >= 0),
    status        TEXT    NOT NULL DEFAULT 'active', -- or 'frozen'
    PRIMARY KEY (org_id, id)
);

-- One row per submission the ledger decided. It spends the idempotency key, for good.
CREATE TABLE IF NOT EXISTS transfers (
    org_id          INTEGER NOT NULL,
    idempotency_key TEXT    NOT NULL,
    sender_id       INTEGER NOT NULL,
    receiver_id     INTEGER NOT NULL,
    amount_cents    INTEGER NOT NULL,           -- 0: a sweep that found nothing
    refused         INTEGER NOT NULL DEFAULT 0, -- 1: not covered by the balance, nothing moved
    PRIMARY KEY (org_id, idempotency_key)
);
