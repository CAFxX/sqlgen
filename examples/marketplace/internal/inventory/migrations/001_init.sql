-- inventory: how many units of a variant a seller has at its one fulfillment location, how many
-- are promised to buyers, and the ledger that explains both.
--
-- A stock item is a (variant, location) pair; with one location per seller (sellers.fulfillment_
-- locations) the location is named by its seller. Three tables:
--
--   stock_movements  the ledger: append-only, every change of a quantity is one row with its
--                    signed deltas of on_hand and reserved. The source of truth.
--   stock_items      the balance: on_hand and reserved, kept equal to the sums of the ledger by
--                    statements that write both at once (Ops.Reconcile and the ledger replay
--                    test check it), for the availability checks that must not scan a ledger.
--   reservations     units promised to a holder (a cart or an order) until a time, then shipped,
--                    released or expired.
--
-- on_hand is what is on the shelf; reserved is what is promised, shipped or not yet. Units may be
-- promised beyond what is on the shelf up to backorder_limit (a backorder: promised, not yet
-- received); they cannot ship until they arrive. Nothing is ever negative.
--
-- Inventory references the key tables catalog.variants and sellers.fulfillment_locations.

CREATE SCHEMA inventory;
GRANT USAGE ON SCHEMA inventory TO marketplace_app, marketplace_operator;
ALTER DEFAULT PRIVILEGES IN SCHEMA inventory GRANT SELECT, INSERT, UPDATE
    ON TABLES TO marketplace_app, marketplace_operator;

CREATE TABLE inventory.stock_items (
    tenant_id       bigint      NOT NULL,
    id              bigint      GENERATED ALWAYS AS IDENTITY,
    variant_id      bigint      NOT NULL,
    seller_id       bigint      NOT NULL,
    on_hand         bigint      NOT NULL DEFAULT 0 CHECK (on_hand BETWEEN 0 AND 1000000000000),
    reserved        bigint      NOT NULL DEFAULT 0 CHECK (reserved BETWEEN 0 AND 1000000000000),
    backorder_limit bigint      NOT NULL DEFAULT 0
        CHECK (backorder_limit BETWEEN 0 AND 1000000000000),
    updated_at      timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (tenant_id, id),
    UNIQUE (tenant_id, variant_id, seller_id),
    FOREIGN KEY (tenant_id, variant_id) REFERENCES catalog.variants (tenant_id, id),
    FOREIGN KEY (tenant_id, seller_id) REFERENCES sellers.fulfillment_locations
        (tenant_id, seller_id),
    CONSTRAINT stock_promised_within_backorder CHECK (reserved <= on_hand + backorder_limit)
);

CREATE TABLE inventory.reservations (
    tenant_id     bigint      NOT NULL,
    id            bigint      GENERATED ALWAYS AS IDENTITY,
    stock_item_id bigint      NOT NULL,
    quantity      bigint      NOT NULL CHECK (quantity BETWEEN 1 AND 1000000000),
    holder        text        NOT NULL CHECK (holder <> '' AND char_length(holder) <= 100),
    status        text        NOT NULL DEFAULT 'active'
        CHECK (status IN ('active', 'committed', 'released', 'expired')),
    created_at    timestamptz NOT NULL DEFAULT now(),
    expires_at    timestamptz NOT NULL,
    settled_at    timestamptz,
    PRIMARY KEY (tenant_id, id),
    FOREIGN KEY (tenant_id, stock_item_id) REFERENCES inventory.stock_items (tenant_id, id),
    CONSTRAINT reservations_expire_within_a_month CHECK (
        expires_at > created_at AND expires_at - created_at <= interval '30 days'),
    CONSTRAINT reservations_are_settled_once_over CHECK ((status = 'active') = (settled_at IS NULL))
);
-- A holder holds an item once at a time (it may hold it again after giving it back), and the
-- reservations of a holder are what its release and its commit read.
CREATE UNIQUE INDEX reservations_holds_an_item_once
    ON inventory.reservations (tenant_id, holder, stock_item_id) WHERE status = 'active';
CREATE INDEX reservations_by_holder ON inventory.reservations (tenant_id, holder, stock_item_id);
-- what the expiry sweep looks for, and what a stock item's reserved quantity is made of
CREATE INDEX reservations_expiring ON inventory.reservations (tenant_id, expires_at, id)
    WHERE status = 'active';
CREATE INDEX reservations_active_by_item ON inventory.reservations (tenant_id, stock_item_id)
    WHERE status = 'active';

-- The ledger. A movement's deltas say what it did to the two quantities: a receipt puts units on
-- the shelf, an adjustment corrects the shelf (a count, a loss), a reserve promises units, a
-- release or expiry takes a promise back, a shipment takes promised units off the shelf.
CREATE TABLE inventory.stock_movements (
    tenant_id      bigint      NOT NULL,
    id             bigint      GENERATED ALWAYS AS IDENTITY,
    stock_item_id  bigint      NOT NULL,
    kind           text        NOT NULL
        CHECK (kind IN ('receipt', 'adjustment', 'reserve', 'release', 'expire', 'ship')),
    on_hand_delta  bigint      NOT NULL CHECK (on_hand_delta BETWEEN -1000000000 AND 1000000000),
    reserved_delta bigint      NOT NULL CHECK (reserved_delta BETWEEN -1000000000 AND 1000000000),
    reservation_id bigint,
    reference      text        CHECK (char_length(reference) <= 100),
    created_at     timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (tenant_id, id),
    FOREIGN KEY (tenant_id, stock_item_id) REFERENCES inventory.stock_items (tenant_id, id),
    FOREIGN KEY (tenant_id, reservation_id) REFERENCES inventory.reservations (tenant_id, id),
    CONSTRAINT movements_have_the_shape_of_their_kind CHECK (CASE kind
        WHEN 'receipt'    THEN on_hand_delta > 0 AND reserved_delta = 0
        WHEN 'adjustment' THEN on_hand_delta <> 0 AND reserved_delta = 0
        WHEN 'reserve'    THEN on_hand_delta = 0 AND reserved_delta > 0
        WHEN 'release'    THEN on_hand_delta = 0 AND reserved_delta < 0
        WHEN 'expire'     THEN on_hand_delta = 0 AND reserved_delta < 0
        WHEN 'ship'       THEN on_hand_delta < 0 AND reserved_delta = on_hand_delta
    END),
    CONSTRAINT movements_of_reservations CHECK (
        (kind IN ('reserve', 'release', 'expire', 'ship')) = (reservation_id IS NOT NULL))
);
CREATE INDEX stock_movements_by_item ON inventory.stock_movements (tenant_id, stock_item_id, id);

-- The ledger is a record: never changed, never removed, by anybody.
CREATE FUNCTION inventory.refuse_change() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
    RAISE EXCEPTION 'the stock ledger is append-only' USING ERRCODE = 'insufficient_privilege';
END
$$;
CREATE TRIGGER stock_movements_append_only BEFORE UPDATE OR DELETE ON inventory.stock_movements
    FOR EACH ROW EXECUTE FUNCTION inventory.refuse_change();
CREATE TRIGGER stock_movements_no_truncate BEFORE TRUNCATE ON inventory.stock_movements
    FOR EACH STATEMENT EXECUTE FUNCTION inventory.refuse_change();
REVOKE UPDATE ON inventory.stock_movements FROM marketplace_app, marketplace_operator;

SELECT platform.enable_tenant_rls(t) FROM unnest(ARRAY['inventory.stock_items',
    'inventory.reservations', 'inventory.stock_movements']::regclass[]) AS t;
