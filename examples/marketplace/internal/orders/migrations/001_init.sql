-- orders: what a buyer is about to buy (the cart) and what a buyer bought (the order, split into
-- one suborder per seller, each line a snapshot of what it cost).
--
--   carts        a buyer's cart: one open at a time, with a revision that every change moves on
--                (the buyer checks out the revision they saw) and the number of its lines
--   cart_items   a listing and a quantity in a cart
--   orders       a placed order: the checkout's idempotency key and the fingerprint of the
--                request, the totals, the cart it came from
--   suborders    the part of an order one seller fulfils, with its totals
--   order_lines  what was bought: the listing, the title and SKU, the unit price, the automatic
--                promotion and the coupon's share, as they were at the checkout
--   order_events what happened to an order, in order: an append-only history for the buyer
--
-- An order is placed by the checkout and leaves that state once: paid, or canceled (payments).
--
-- What keeps a cart's count equal to its lines and an order's totals equal to the sums of its
-- lines is the module's statements (sqlgen.yaml): the count moves in the statement that writes the
-- lines, and an order, its suborders and its lines are written by one statement from one reading of
-- the cart and the prices. What the database itself guarantees is what the constraints below
-- state: the bounds, the arithmetic of each line and of each total, a line in the suborder of its
-- order and of its seller, one open cart per buyer, one order per cart and per idempotency key,
-- and privileges: an order and its events are a record that the roles of the application can add
-- and never remove; of an order they can change the status only, and of its events nothing.
--
-- Orders references the key tables tenants.parties (the buyer), sellers.sellers and
-- sellers.listings, catalog.variants and pricing.promotions (never deleted, only ended).

CREATE SCHEMA orders;
GRANT USAGE ON SCHEMA orders TO marketplace_app, marketplace_operator;
ALTER DEFAULT PRIVILEGES IN SCHEMA orders GRANT SELECT, INSERT
    ON TABLES TO marketplace_app, marketplace_operator;

-- ---- Carts ----

-- A buyer has at most one open cart; a checkout closes it and the next change opens another. Every
-- change of the cart moves its revision on, in the statement that locks the cart's row, so that
-- a checkout of the revision the buyer saw finds nothing changed since. A revision is the next of
-- one sequence, so that it names one state of one cart (a buyer's next cart does not start again
-- at the revision of the last).
CREATE SEQUENCE orders.cart_revisions;
GRANT USAGE ON SEQUENCE orders.cart_revisions TO marketplace_app, marketplace_operator;
CREATE TABLE orders.carts (
    tenant_id      bigint      NOT NULL,
    id             bigint      GENERATED ALWAYS AS IDENTITY,
    buyer_party_id bigint      NOT NULL,
    status         text        NOT NULL DEFAULT 'open' CHECK (status IN ('open', 'checked_out')),
    revision       bigint      NOT NULL DEFAULT nextval('orders.cart_revisions'),
    line_count     int         NOT NULL DEFAULT 0,
    created_at     timestamptz NOT NULL DEFAULT now(),
    updated_at     timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (tenant_id, id),
    FOREIGN KEY (tenant_id, buyer_party_id) REFERENCES tenants.parties (tenant_id, id),
    CONSTRAINT carts_lines_within_bound CHECK (line_count BETWEEN 0 AND 100)
);
CREATE UNIQUE INDEX carts_one_open_per_buyer ON orders.carts (tenant_id, buyer_party_id)
    WHERE status = 'open';
GRANT UPDATE (status, revision, line_count, updated_at) ON orders.carts
    TO marketplace_app, marketplace_operator;

CREATE TABLE orders.cart_items (
    tenant_id  bigint      NOT NULL,
    cart_id    bigint      NOT NULL,
    listing_id bigint      NOT NULL,
    quantity   int         NOT NULL CHECK (quantity BETWEEN 1 AND 1000),
    added_at   timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (tenant_id, cart_id, listing_id),
    FOREIGN KEY (tenant_id, cart_id) REFERENCES orders.carts (tenant_id, id),
    FOREIGN KEY (tenant_id, listing_id) REFERENCES sellers.listings (tenant_id, id)
);
GRANT UPDATE (quantity), DELETE ON orders.cart_items TO marketplace_app, marketplace_operator;

-- ---- Orders ----

-- The idempotency key is the buyer's: unique per buyer, and the fingerprint (SHA-256 of the
-- request: the cart's revision, the coupon and the amount the buyer agreed to pay) tells a retry
-- from another request under the same key. status is the one thing about an order that changes,
-- once, in the statement that appends the event that says so (Conclude).
CREATE TABLE orders.orders (
    tenant_id           bigint      NOT NULL,
    id                  bigint      GENERATED ALWAYS AS IDENTITY,
    public_id           uuid        NOT NULL DEFAULT uuidv7(),
    buyer_party_id      bigint      NOT NULL,
    cart_id             bigint      NOT NULL,
    idempotency_key     text        NOT NULL
        CHECK (idempotency_key ~ '^[A-Za-z0-9][A-Za-z0-9._:-]{0,63}$'),
    fingerprint         bytea       NOT NULL CHECK (octet_length(fingerprint) = 32),
    status              text        NOT NULL DEFAULT 'placed'
        CHECK (status IN ('placed', 'paid', 'canceled')),
    coupon_promotion_id bigint,
    line_count          int         NOT NULL CHECK (line_count BETWEEN 1 AND 100),
    subtotal_minor      bigint      NOT NULL CHECK (subtotal_minor >= 0),
    discount_minor      bigint      NOT NULL CHECK (discount_minor BETWEEN 0 AND subtotal_minor),
    total_minor         bigint      NOT NULL,
    placed_at           timestamptz NOT NULL,
    PRIMARY KEY (tenant_id, id),
    UNIQUE (tenant_id, public_id),
    UNIQUE (tenant_id, buyer_party_id, idempotency_key),
    UNIQUE (tenant_id, cart_id),
    FOREIGN KEY (tenant_id, buyer_party_id) REFERENCES tenants.parties (tenant_id, id),
    FOREIGN KEY (tenant_id, cart_id) REFERENCES orders.carts (tenant_id, id),
    FOREIGN KEY (tenant_id, coupon_promotion_id) REFERENCES pricing.promotions (tenant_id, id),
    CONSTRAINT orders_total_is_subtotal_less_discount CHECK (
        total_minor = subtotal_minor - discount_minor)
);
GRANT UPDATE (status) ON orders.orders TO marketplace_app, marketplace_operator;

CREATE TABLE orders.suborders (
    tenant_id      bigint NOT NULL,
    id             bigint GENERATED ALWAYS AS IDENTITY,
    public_id      uuid   NOT NULL DEFAULT uuidv7(),
    order_id       bigint NOT NULL,
    seller_id      bigint NOT NULL,
    line_count     int    NOT NULL CHECK (line_count BETWEEN 1 AND 100),
    subtotal_minor bigint NOT NULL CHECK (subtotal_minor >= 0),
    discount_minor bigint NOT NULL CHECK (discount_minor BETWEEN 0 AND subtotal_minor),
    total_minor    bigint NOT NULL,
    PRIMARY KEY (tenant_id, id),
    UNIQUE (tenant_id, public_id),
    UNIQUE (tenant_id, order_id, seller_id),
    -- what a line's foreign key names: the suborder of its order and of its seller
    UNIQUE (tenant_id, id, order_id, seller_id),
    -- what a ledger posting's and a shipment's names: the suborder of its seller
    UNIQUE (tenant_id, id, seller_id),
    -- what an order event's names: the suborder of its order
    UNIQUE (tenant_id, id, order_id),
    FOREIGN KEY (tenant_id, order_id) REFERENCES orders.orders (tenant_id, id),
    FOREIGN KEY (tenant_id, seller_id) REFERENCES sellers.sellers (tenant_id, id),
    CONSTRAINT suborders_total_is_subtotal_less_discount CHECK (
        total_minor = subtotal_minor - discount_minor)
);

-- A line's money: quantity units at unit_price_minor, less unit_discount_minor per unit (the best
-- automatic promotion, promotion_id) and coupon_discount_minor in all (its share of the coupon).
-- The constraints hold each line's arithmetic; what the line cost is what the checkout read.
CREATE TABLE orders.order_lines (
    tenant_id             bigint NOT NULL,
    id                    bigint GENERATED ALWAYS AS IDENTITY,
    order_id              bigint NOT NULL,
    suborder_id           bigint NOT NULL,
    seller_id             bigint NOT NULL,
    listing_id            bigint NOT NULL,
    variant_id            bigint NOT NULL,
    title                 text   NOT NULL CHECK (title <> ''),
    sku                   text   NOT NULL,
    quantity              int    NOT NULL CHECK (quantity BETWEEN 1 AND 1000),
    unit_price_minor      bigint NOT NULL CHECK (unit_price_minor >= 0),
    unit_discount_minor   bigint NOT NULL
        CHECK (unit_discount_minor BETWEEN 0 AND unit_price_minor),
    promotion_id          bigint,
    coupon_discount_minor bigint NOT NULL CHECK (coupon_discount_minor >= 0),
    total_minor           bigint NOT NULL CHECK (total_minor >= 0),
    PRIMARY KEY (tenant_id, id),
    UNIQUE (tenant_id, order_id, listing_id),
    FOREIGN KEY (tenant_id, suborder_id, order_id, seller_id)
        REFERENCES orders.suborders (tenant_id, id, order_id, seller_id),
    FOREIGN KEY (tenant_id, listing_id) REFERENCES sellers.listings (tenant_id, id),
    FOREIGN KEY (tenant_id, variant_id) REFERENCES catalog.variants (tenant_id, id),
    FOREIGN KEY (tenant_id, promotion_id) REFERENCES pricing.promotions (tenant_id, id),
    CONSTRAINT order_lines_total_is_the_price_less_discounts CHECK (
        total_minor = quantity * (unit_price_minor - unit_discount_minor) - coupon_discount_minor)
);

-- What happened to an order, numbered from 1 in the order it happened: the history the buyer's
-- order page shows. It is an event log, not event sourcing: the order's row is its state, written
-- in the statement that appends the event. The checkout appends 'placed', the end of the payment
-- 'paid' or 'canceled'; what happens afterwards happens to one seller's part (suborder_id).
-- The roles of the application can add an event and never change or remove one (the schema's
-- default privileges).
CREATE TABLE orders.order_events (
    tenant_id   bigint      NOT NULL,
    id          bigint      GENERATED ALWAYS AS IDENTITY,
    order_id    bigint      NOT NULL,
    suborder_id bigint,
    sequence    int         NOT NULL CHECK (sequence > 0),
    kind        text        NOT NULL CHECK (kind IN ('placed', 'paid', 'canceled', 'shipped',
        'delivered', 'suborder_canceled', 'return_requested', 'refunded')),
    occurred_at timestamptz NOT NULL,
    PRIMARY KEY (tenant_id, id),
    UNIQUE (tenant_id, order_id, sequence),
    FOREIGN KEY (tenant_id, order_id) REFERENCES orders.orders (tenant_id, id),
    FOREIGN KEY (tenant_id, suborder_id, order_id)
        REFERENCES orders.suborders (tenant_id, id, order_id),
    CONSTRAINT order_events_of_a_suborder_name_it CHECK ((suborder_id IS NOT NULL)
        = (kind IN ('shipped', 'delivered', 'suborder_canceled', 'return_requested', 'refunded')))
);

-- Row-level security: see platform/migrations/001_tenant_context.sql.
ALTER TABLE orders.carts ENABLE ROW LEVEL SECURITY, FORCE ROW LEVEL SECURITY,
    ALTER COLUMN tenant_id SET STATISTICS 0;
CREATE POLICY tenant_isolation ON orders.carts
    USING (tenant_id = nullif(current_setting('app.tenant_id', true), '')::bigint);
ALTER TABLE orders.cart_items ENABLE ROW LEVEL SECURITY, FORCE ROW LEVEL SECURITY,
    ALTER COLUMN tenant_id SET STATISTICS 0;
CREATE POLICY tenant_isolation ON orders.cart_items
    USING (tenant_id = nullif(current_setting('app.tenant_id', true), '')::bigint);
ALTER TABLE orders.orders ENABLE ROW LEVEL SECURITY, FORCE ROW LEVEL SECURITY,
    ALTER COLUMN tenant_id SET STATISTICS 0;
CREATE POLICY tenant_isolation ON orders.orders
    USING (tenant_id = nullif(current_setting('app.tenant_id', true), '')::bigint);
ALTER TABLE orders.suborders ENABLE ROW LEVEL SECURITY, FORCE ROW LEVEL SECURITY,
    ALTER COLUMN tenant_id SET STATISTICS 0;
CREATE POLICY tenant_isolation ON orders.suborders
    USING (tenant_id = nullif(current_setting('app.tenant_id', true), '')::bigint);
ALTER TABLE orders.order_lines ENABLE ROW LEVEL SECURITY, FORCE ROW LEVEL SECURITY,
    ALTER COLUMN tenant_id SET STATISTICS 0;
CREATE POLICY tenant_isolation ON orders.order_lines
    USING (tenant_id = nullif(current_setting('app.tenant_id', true), '')::bigint);
ALTER TABLE orders.order_events ENABLE ROW LEVEL SECURITY, FORCE ROW LEVEL SECURITY,
    ALTER COLUMN tenant_id SET STATISTICS 0;
CREATE POLICY tenant_isolation ON orders.order_events
    USING (tenant_id = nullif(current_setting('app.tenant_id', true), '')::bigint);
