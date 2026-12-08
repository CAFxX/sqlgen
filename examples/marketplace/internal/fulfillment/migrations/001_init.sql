-- fulfillment: what becomes of a paid order, one shipment for each seller's part of it.
--
--   shipments     one per suborder, with how long its units may be returned and whether its money
--                 has been released to the seller
--   returns       the units the buyer asked to send back, until the seller receives them or the
--                 time to send them runs out
--   return_lines  what each return is of, by the listing the order's line is of
--
-- What keeps a shipment's steps in order is the module's one statement that takes them
-- (sqlgen.yaml): it moves a shipment only from a state that may be followed by the new one, by its
-- seller. That no more units come back than were bought, none once the money is released, and at
-- most 3 returns of a shipment are asked for (each counted on it, and a constraint holds the count)
-- is the module's statements too, under the shipment's row lock. What the database itself
-- guarantees is what the constraints below state: one shipment per suborder, of its seller, the
-- parcel and the instants of the states that have them, money released only of a shipped one, one
-- return of a shipment open at a time and one under a key, and privileges: of a shipment only its
-- state, parcel, return window, release and count of returns change, of a return its status and
-- whether each line went back on the shelf, and none can be removed.

CREATE SCHEMA fulfillment;
GRANT USAGE ON SCHEMA fulfillment TO marketplace_app, marketplace_operator;
ALTER DEFAULT PRIVILEGES IN SCHEMA fulfillment GRANT SELECT, INSERT
    ON TABLES TO marketplace_app, marketplace_operator;

-- ship_by is when the seller's time to ship ends: from then the sweep may cancel the shipment.
-- return_by is when the buyer's time to ask for a return ends: from then the suborder's money may
-- be released to the seller, which released_at records; it only ever moves earlier. return_count
-- counts the returns asked for, expired ones included.
CREATE TABLE fulfillment.shipments (
    tenant_id    bigint      NOT NULL,
    suborder_id  bigint      NOT NULL,
    seller_id    bigint      NOT NULL,
    status       text        NOT NULL DEFAULT 'awaiting'
        CHECK (status IN ('awaiting', 'shipped', 'delivered', 'canceled')),
    ship_by      timestamptz NOT NULL,
    carrier      text        CHECK (carrier <> '' AND char_length(carrier) <= 50),
    tracking     text        CHECK (tracking <> '' AND char_length(tracking) <= 100),
    shipped_at   timestamptz,
    delivered_at timestamptz,
    return_by    timestamptz,
    released_at  timestamptz,
    return_count int         NOT NULL DEFAULT 0
        CONSTRAINT shipments_returns_within_limit CHECK (return_count BETWEEN 0 AND 3),
    PRIMARY KEY (tenant_id, suborder_id),
    FOREIGN KEY (tenant_id, suborder_id, seller_id)
        REFERENCES orders.suborders (tenant_id, id, seller_id),
    CONSTRAINT shipments_shipped_have_a_parcel CHECK (
        num_nonnulls(shipped_at, carrier, tracking)
            = CASE WHEN status IN ('shipped', 'delivered') THEN 3 ELSE 0 END),
    CONSTRAINT shipments_delivered_say_when CHECK (
        (delivered_at IS NOT NULL) = (status = 'delivered')),
    CONSTRAINT shipments_shipped_may_be_returned CHECK (
        (return_by IS NOT NULL) = (status IN ('shipped', 'delivered'))),
    CONSTRAINT shipments_released_were_shipped CHECK (
        released_at IS NULL OR status IN ('shipped', 'delivered'))
);
GRANT UPDATE (status, carrier, tracking, shipped_at, delivered_at, return_by, released_at,
    return_count) ON fulfillment.shipments TO marketplace_app, marketplace_operator;

-- What the sweep reads, across the marketplaces (so the index does not start with the tenant).
CREATE INDEX shipments_overdue ON fulfillment.shipments (ship_by, tenant_id, suborder_id)
    WHERE status = 'awaiting';
-- What a payout run releases: of one marketplace, what may no longer be returned.
CREATE INDEX shipments_unreleased ON fulfillment.shipments (tenant_id, return_by, suborder_id)
    WHERE released_at IS NULL AND return_by IS NOT NULL;

-- key is the buyer's name for the request that opened the return, which a repeat of it is answered
-- by. receive_by is when the buyer's time to get the units to the seller ends: from then the sweep
-- may expire the return.
CREATE TABLE fulfillment.returns (
    tenant_id   bigint      NOT NULL,
    id          bigint      GENERATED ALWAYS AS IDENTITY,
    public_id   uuid        NOT NULL DEFAULT uuidv7(),
    suborder_id bigint      NOT NULL,
    key         text        NOT NULL CHECK (key <> '' AND char_length(key) <= 64),
    status      text        NOT NULL DEFAULT 'requested'
        CHECK (status IN ('requested', 'received', 'expired')),
    receive_by  timestamptz NOT NULL,
    created_at  timestamptz NOT NULL DEFAULT statement_timestamp(),
    updated_at  timestamptz NOT NULL DEFAULT statement_timestamp(),
    PRIMARY KEY (tenant_id, id),
    UNIQUE (tenant_id, public_id),
    CONSTRAINT returns_asked_once UNIQUE (tenant_id, suborder_id, key),
    FOREIGN KEY (tenant_id, suborder_id)
        REFERENCES fulfillment.shipments (tenant_id, suborder_id)
);
GRANT UPDATE (status, updated_at) ON fulfillment.returns TO marketplace_app, marketplace_operator;
CREATE UNIQUE INDEX returns_one_open ON fulfillment.returns (tenant_id, suborder_id)
    WHERE status = 'requested';
-- What the sweep reads, across the marketplaces.
CREATE INDEX returns_overdue ON fulfillment.returns (receive_by, tenant_id, id)
    WHERE status = 'requested';

-- restock is the seller's word at receipt: whether the units went back on the shelf.
CREATE TABLE fulfillment.return_lines (
    tenant_id  bigint NOT NULL,
    return_id  bigint NOT NULL,
    listing_id bigint NOT NULL,
    quantity   int    NOT NULL CHECK (quantity BETWEEN 1 AND 1000),
    restock    boolean,
    PRIMARY KEY (tenant_id, return_id, listing_id),
    FOREIGN KEY (tenant_id, return_id) REFERENCES fulfillment.returns (tenant_id, id)
);
GRANT UPDATE (restock) ON fulfillment.return_lines TO marketplace_app, marketplace_operator;

-- Row-level security: see platform/migrations/001_tenant_context.sql.
ALTER TABLE fulfillment.shipments ENABLE ROW LEVEL SECURITY, FORCE ROW LEVEL SECURITY,
    ALTER COLUMN tenant_id SET STATISTICS 0;
CREATE POLICY tenant_isolation ON fulfillment.shipments
    USING (tenant_id = nullif(current_setting('app.tenant_id', true), '')::bigint);
ALTER TABLE fulfillment.returns ENABLE ROW LEVEL SECURITY, FORCE ROW LEVEL SECURITY,
    ALTER COLUMN tenant_id SET STATISTICS 0;
CREATE POLICY tenant_isolation ON fulfillment.returns
    USING (tenant_id = nullif(current_setting('app.tenant_id', true), '')::bigint);
ALTER TABLE fulfillment.return_lines ENABLE ROW LEVEL SECURITY, FORCE ROW LEVEL SECURITY,
    ALTER COLUMN tenant_id SET STATISTICS 0;
CREATE POLICY tenant_isolation ON fulfillment.return_lines
    USING (tenant_id = nullif(current_setting('app.tenant_id', true), '')::bigint);
