-- inventory: how many units of a variant a seller has at its one fulfillment location, how many
-- are promised to buyers, and the ledger that explains both.
--
-- A stock item is a (variant, location) pair; with one location per seller (sellers.fulfillment_
-- locations) the location is named by its seller. Three tables:
--
--   stock_movements  the ledger: append-only, every change of a quantity is one row with its
--                    signed deltas of on_hand and reserved. The source of truth.
--   stock_items      the balance: on_hand and reserved, equal to the sums of the ledger because
--                    the statements that write a movement change it by the same amount, for the
--                    availability checks that must not scan a ledger.
--   reservations     units promised to a holder (a cart or an order) until a time, then shipped,
--                    released or expired.
--
-- What keeps them in step is the module's statements (sqlgen.yaml), each of which writes a movement
-- and the change it explains to the balance (and to the reservation it belongs to), in one
-- statement.
-- What the database itself guarantees is what the constraints below state: no quantity negative,
-- nothing promised beyond the shelf and the backorder limit, one hold of an item per holder, a
-- movement of the shape of its kind, a ledger that cannot be changed or removed by the roles of the
-- application. That the balance is the sum of the ledger holds as long as the module's statements
-- are the only writers (Reconcile checks it); a writer that updates a balance by hand can break it.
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
        CHECK (status IN ('active', 'confirmed', 'committed', 'released', 'expired')),
    -- the instant the hold was made (not the start of its transaction), which it expires after
    created_at    timestamptz NOT NULL DEFAULT statement_timestamp(),
    expires_at    timestamptz NOT NULL,
    settled_at    timestamptz,
    PRIMARY KEY (tenant_id, id),
    FOREIGN KEY (tenant_id, stock_item_id) REFERENCES inventory.stock_items (tenant_id, id),
    CONSTRAINT reservations_expire_within_a_month CHECK (
        expires_at > created_at AND expires_at - created_at <= interval '30 days'),
    CONSTRAINT reservations_are_settled_once_over CHECK (
        (status IN ('active', 'confirmed')) = (settled_at IS NULL))
);
-- A holder holds an item once at a time (it may hold it again after giving it back), and the
-- reservations of a holder are what its release and its commit read.
CREATE UNIQUE INDEX reservations_holds_an_item_once
    ON inventory.reservations (tenant_id, holder, stock_item_id)
    WHERE status IN ('active', 'confirmed');
CREATE INDEX reservations_by_holder ON inventory.reservations (tenant_id, holder, stock_item_id);
-- what the expiry sweep looks for, and what a stock item's reserved quantity is made of
CREATE INDEX reservations_expiring ON inventory.reservations (tenant_id, expires_at, id)
    WHERE status = 'active';
CREATE INDEX reservations_open_by_item ON inventory.reservations (tenant_id, stock_item_id)
    WHERE status IN ('active', 'confirmed');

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
        (kind IN ('reserve', 'release', 'expire', 'ship')) = (reservation_id IS NOT NULL)),
    -- a delivery or a count has the reference it is told by, once (below); nothing else has one
    CONSTRAINT movements_referenced CHECK (
        (kind IN ('receipt', 'adjustment')) = (reference IS NOT NULL AND reference <> ''))
);
CREATE INDEX stock_movements_by_item ON inventory.stock_movements (tenant_id, stock_item_id, id);
-- A delivery or a count is told once per item: a retry of it is refused, not applied twice.
CREATE UNIQUE INDEX stock_movements_reference_once
    ON inventory.stock_movements (tenant_id, stock_item_id, reference)
    WHERE kind IN ('receipt', 'adjustment');

-- The ledger is a record: the roles of the application add to it, and never change or remove a
-- row. A reservation changes only its status and when it ended: what it holds, for whom and until
-- when are fixed when it is made.
REVOKE UPDATE ON inventory.stock_movements FROM marketplace_app, marketplace_operator;
REVOKE UPDATE ON inventory.reservations FROM marketplace_app, marketplace_operator;
GRANT UPDATE (status, settled_at) ON inventory.reservations
    TO marketplace_app, marketplace_operator;

-- Row-level security: see platform/migrations/001_tenant_context.sql.
ALTER TABLE inventory.stock_items ENABLE ROW LEVEL SECURITY, FORCE ROW LEVEL SECURITY,
    ALTER COLUMN tenant_id SET STATISTICS 0;
CREATE POLICY tenant_isolation ON inventory.stock_items
    USING (tenant_id = nullif(current_setting('app.tenant_id', true), '')::bigint);
ALTER TABLE inventory.reservations ENABLE ROW LEVEL SECURITY, FORCE ROW LEVEL SECURITY,
    ALTER COLUMN tenant_id SET STATISTICS 0;
CREATE POLICY tenant_isolation ON inventory.reservations
    USING (tenant_id = nullif(current_setting('app.tenant_id', true), '')::bigint);
ALTER TABLE inventory.stock_movements ENABLE ROW LEVEL SECURITY, FORCE ROW LEVEL SECURITY,
    ALTER COLUMN tenant_id SET STATISTICS 0;
CREATE POLICY tenant_isolation ON inventory.stock_movements
    USING (tenant_id = nullif(current_setting('app.tenant_id', true), '')::bigint);
