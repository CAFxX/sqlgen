-- payments: how the money of an order is taken, event sourced.
--
--   events   what happened to a payment, in order: append-only, and the authoritative history
--   intents  the projection of those events: one per order, with the state the next step starts at
--   inbox    what the provider notified, once per event of the provider, with what came of it
--
-- What keeps a projection equal to the replay of its events is the module's statements
-- (sqlgen.yaml): the statement that moves an intent on appends the event, and moves it only from a
-- state that may be followed by the new one. What the database itself guarantees is what the
-- constraints below state: one intent per order, numbered events, one notification per provider
-- event, and privileges: events can be added and never changed or removed, and of an intent only
-- its state moves (never its order, amount or currency).

CREATE SCHEMA payments;
GRANT USAGE ON SCHEMA payments TO marketplace_app, marketplace_operator;
ALTER DEFAULT PRIVILEGES IN SCHEMA payments GRANT SELECT, INSERT
    ON TABLES TO marketplace_app, marketplace_operator;

-- The amount and currency are what the buyer agreed to pay, fixed when the checkout opens the
-- intent; zero is an order that costs nothing, whose payment moves through the same states without
-- a provider. checkout_reference is the checkout's name in the other modules (the holder of its
-- stock, the reference of its coupon). expires_at is the end of the payment window: no earlier
-- than which the payment may be given up, and no later than the end of the stock's hold.
CREATE TABLE payments.intents (
    tenant_id           bigint      NOT NULL,
    id                  bigint      GENERATED ALWAYS AS IDENTITY,
    public_id           uuid        NOT NULL DEFAULT uuidv7(),
    order_id            bigint      NOT NULL,
    checkout_reference  text        NOT NULL
        CHECK (checkout_reference <> '' AND char_length(checkout_reference) <= 100),
    amount_minor        bigint      NOT NULL CHECK (amount_minor >= 0),
    currency            text        NOT NULL CHECK (currency ~ '^[A-Z]{3}$'),
    status              text        NOT NULL DEFAULT 'requires_authorization'
        CHECK (status IN ('requires_authorization', 'authorization_pending', 'authorized',
            'capturing', 'captured', 'declined', 'expired', 'voided', 'failed')),
    -- the sequence of the last event
    version             int         NOT NULL DEFAULT 1 CHECK (version > 0),
    -- who the payment is with and the provider's id of it, from the first answer that says
    provider            text        CHECK (provider <> '' AND char_length(provider) <= 50),
    provider_payment_id text
        CHECK (provider_payment_id <> '' AND char_length(provider_payment_id) <= 255),
    expires_at          timestamptz NOT NULL,
    created_at          timestamptz NOT NULL DEFAULT now(),
    updated_at          timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (tenant_id, id),
    UNIQUE (tenant_id, public_id),
    UNIQUE (tenant_id, order_id),
    UNIQUE (tenant_id, provider, provider_payment_id),
    FOREIGN KEY (tenant_id, order_id) REFERENCES orders.orders (tenant_id, id),
    CONSTRAINT intents_provider_id_has_a_provider CHECK (
        provider_payment_id IS NULL OR provider IS NOT NULL)
);
GRANT UPDATE (status, version, provider, provider_payment_id, updated_at) ON payments.intents
    TO marketplace_app, marketplace_operator;

-- The history, numbered from 1 per intent. provider_event_id is set when a notification of the
-- provider made the change.
CREATE TABLE payments.events (
    tenant_id         bigint      NOT NULL,
    id                bigint      GENERATED ALWAYS AS IDENTITY,
    intent_id         bigint      NOT NULL,
    sequence          int         NOT NULL CHECK (sequence > 0),
    kind              text        NOT NULL
        CHECK (kind IN ('created', 'authorization_pending', 'authorized', 'declined',
            'capture_started', 'captured', 'voided', 'expired', 'failed')),
    amount_minor      bigint      NOT NULL CHECK (amount_minor >= 0),
    provider_event_id text,
    schema_version    int         NOT NULL DEFAULT 1 CHECK (schema_version > 0),
    occurred_at       timestamptz NOT NULL DEFAULT statement_timestamp(),
    PRIMARY KEY (tenant_id, id),
    UNIQUE (tenant_id, intent_id, sequence),
    FOREIGN KEY (tenant_id, intent_id) REFERENCES payments.intents (tenant_id, id)
);

-- What the provider notified: the payment it names (which may name none of this marketplace), what
-- it says, the verified body byte for byte as it was received (the record of what was said; its
-- signature is not kept, so the row alone does not prove who said it), and what came of it. outcome
-- is set in the transaction that inserts the row.
CREATE TABLE payments.inbox (
    tenant_id           bigint      NOT NULL,
    provider            text        NOT NULL CHECK (provider <> ''),
    provider_event_id   text        NOT NULL
        CHECK (provider_event_id <> '' AND char_length(provider_event_id) <= 255),
    payment             uuid        NOT NULL,
    kind                text        NOT NULL CHECK (kind IN ('authorized', 'declined', 'captured')),
    amount_minor        bigint      NOT NULL CHECK (amount_minor >= 0),
    currency            text        NOT NULL CHECK (currency ~ '^[A-Z]{3}$'),
    provider_payment_id text        NOT NULL CHECK (provider_payment_id <> ''),
    payload             bytea       NOT NULL CHECK (octet_length(payload) <= 16384),
    received_at         timestamptz NOT NULL DEFAULT now(),
    outcome             text        CHECK (outcome IN ('applied', 'stale', 'rejected')),
    reason              text,
    PRIMARY KEY (tenant_id, provider, provider_event_id),
    FOREIGN KEY (tenant_id) REFERENCES tenants.tenants (id)
);
GRANT UPDATE (outcome, reason) ON payments.inbox TO marketplace_app, marketplace_operator;

-- What reconciliation reads, across the marketplaces (so neither index starts with the tenant): the
-- payments not final, by the end of their window, and the notifications still disputed.
CREATE INDEX intents_unfinished ON payments.intents (expires_at, tenant_id, id)
    WHERE status IN ('requires_authorization', 'authorization_pending', 'authorized', 'capturing');
CREATE INDEX inbox_disputed ON payments.inbox (tenant_id, provider, provider_event_id)
    WHERE outcome = 'rejected';

-- Row-level security: see platform/migrations/001_tenant_context.sql.
ALTER TABLE payments.intents ENABLE ROW LEVEL SECURITY, FORCE ROW LEVEL SECURITY,
    ALTER COLUMN tenant_id SET STATISTICS 0;
CREATE POLICY tenant_isolation ON payments.intents
    USING (tenant_id = nullif(current_setting('app.tenant_id', true), '')::bigint);
ALTER TABLE payments.events ENABLE ROW LEVEL SECURITY, FORCE ROW LEVEL SECURITY,
    ALTER COLUMN tenant_id SET STATISTICS 0;
CREATE POLICY tenant_isolation ON payments.events
    USING (tenant_id = nullif(current_setting('app.tenant_id', true), '')::bigint);
ALTER TABLE payments.inbox ENABLE ROW LEVEL SECURITY, FORCE ROW LEVEL SECURITY,
    ALTER COLUMN tenant_id SET STATISTICS 0;
CREATE POLICY tenant_isolation ON payments.inbox
    USING (tenant_id = nullif(current_setting('app.tenant_id', true), '')::bigint);
