-- fulfillment: what becomes of a paid order, one shipment for each seller's part of it.
--
-- What keeps a shipment's steps in order is the module's one statement that takes them
-- (sqlgen.yaml): it moves a shipment only from a state that may be followed by the new one, by its
-- seller. What the database itself guarantees is what the constraints below state: one shipment per
-- suborder, of its seller, the parcel and the instants of the states that have them, and
-- privileges: of a shipment only its state and parcel change, and none can be removed.

CREATE SCHEMA fulfillment;
GRANT USAGE ON SCHEMA fulfillment TO marketplace_app, marketplace_operator;
ALTER DEFAULT PRIVILEGES IN SCHEMA fulfillment GRANT SELECT, INSERT
    ON TABLES TO marketplace_app, marketplace_operator;

-- ship_by is when the seller's time to ship ends: from then the sweep may cancel the shipment.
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
    PRIMARY KEY (tenant_id, suborder_id),
    FOREIGN KEY (tenant_id, suborder_id, seller_id)
        REFERENCES orders.suborders (tenant_id, id, seller_id),
    CONSTRAINT shipments_shipped_have_a_parcel CHECK (
        num_nonnulls(shipped_at, carrier, tracking)
            = CASE WHEN status IN ('shipped', 'delivered') THEN 3 ELSE 0 END),
    CONSTRAINT shipments_delivered_say_when CHECK (
        (delivered_at IS NOT NULL) = (status = 'delivered'))
);
GRANT UPDATE (status, carrier, tracking, shipped_at, delivered_at) ON fulfillment.shipments
    TO marketplace_app, marketplace_operator;

-- What the sweep reads, across the marketplaces (so the index does not start with the tenant).
CREATE INDEX shipments_overdue ON fulfillment.shipments (ship_by, tenant_id, suborder_id)
    WHERE status = 'awaiting';

-- Row-level security: see platform/migrations/001_tenant_context.sql.
ALTER TABLE fulfillment.shipments ENABLE ROW LEVEL SECURITY, FORCE ROW LEVEL SECURITY,
    ALTER COLUMN tenant_id SET STATISTICS 0;
CREATE POLICY tenant_isolation ON fulfillment.shipments
    USING (tenant_id = nullif(current_setting('app.tenant_id', true), '')::bigint);
