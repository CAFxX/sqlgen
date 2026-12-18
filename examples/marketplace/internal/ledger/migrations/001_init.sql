-- ledger: a double-entry record of the money that moved.
--
--   terms     what the marketplace takes of a sale: one row per marketplace, written when it is
--             provisioned
--   journals  one per money fact, named by it (reference), so that a fact is posted once
--   postings  the amounts of a journal, each from one account to another
--   payouts   the money being sent, or sent, to a seller, with what became of it
--
-- Every journal balances by the shape of its rows: a posting carries a debit account, a credit
-- account and ONE amount. The chart of accounts is closed (the module's Account): the money held
-- at the provider (clearing, an asset), the marketplace's commission (revenue), and what it owes
-- each seller, before it may be paid out (seller_pending) and after (seller_available). No balance
-- is stored: a balance is the sum of the postings.
--
-- What the database itself guarantees is what the constraints below state, and privileges: the
-- roles of the application can add journals and postings and never change or remove them, of a
-- payout only its status changes, and the application cannot write terms. A seller has one payout
-- under way at a time, and its payouts are numbered, each number once. That a journal is posted
-- only of a fact that happened, with the amounts of its order, and a payout opened only for what
-- the seller is owed, is the module's statements.

CREATE SCHEMA ledger;
GRANT USAGE ON SCHEMA ledger TO marketplace_app, marketplace_operator;
ALTER DEFAULT PRIVILEGES IN SCHEMA ledger GRANT SELECT, INSERT
    ON TABLES TO marketplace_app, marketplace_operator;

-- The commission of a suborder is commission_bps ten-thousandths of its total, in whole minor
-- units, rounded down.
CREATE TABLE ledger.terms (
    tenant_id      bigint NOT NULL,
    commission_bps int    NOT NULL CHECK (commission_bps BETWEEN 0 AND 10000),
    PRIMARY KEY (tenant_id),
    FOREIGN KEY (tenant_id) REFERENCES tenants.tenants (id)
);
REVOKE INSERT ON ledger.terms FROM marketplace_app;

CREATE TABLE ledger.journals (
    tenant_id bigint      NOT NULL,
    id        bigint      GENERATED ALWAYS AS IDENTITY,
    -- the idempotency key of the fact: its kind and the id of what happened
    reference text        NOT NULL,
    kind      text        NOT NULL CHECK (kind IN ('capture', 'refund', 'release', 'payout')),
    posted_at timestamptz NOT NULL DEFAULT statement_timestamp(),
    PRIMARY KEY (tenant_id, id),
    UNIQUE (tenant_id, reference),
    FOREIGN KEY (tenant_id) REFERENCES tenants.tenants (id),
    CONSTRAINT journals_reference_names_its_kind CHECK (starts_with(reference, kind || ':'))
);

-- seller_id is whose account a seller's account is: a posting between the marketplace's own
-- accounts names none. suborder_id is what the money is about: a posting that names both names the
-- suborder's seller (a foreign key with a null column is not checked, hence the one on each too).
CREATE TABLE ledger.postings (
    tenant_id    bigint NOT NULL,
    id           bigint GENERATED ALWAYS AS IDENTITY,
    journal_id   bigint NOT NULL,
    debit        text   NOT NULL
        CHECK (debit IN ('clearing', 'commission', 'seller_pending', 'seller_available')),
    credit       text   NOT NULL
        CHECK (credit IN ('clearing', 'commission', 'seller_pending', 'seller_available')),
    seller_id    bigint,
    suborder_id  bigint,
    amount_minor bigint NOT NULL CHECK (amount_minor > 0),
    PRIMARY KEY (tenant_id, id),
    FOREIGN KEY (tenant_id, journal_id) REFERENCES ledger.journals (tenant_id, id),
    FOREIGN KEY (tenant_id, seller_id) REFERENCES sellers.sellers (tenant_id, id),
    FOREIGN KEY (tenant_id, suborder_id) REFERENCES orders.suborders (tenant_id, id),
    FOREIGN KEY (tenant_id, suborder_id, seller_id)
        REFERENCES orders.suborders (tenant_id, id, seller_id),
    CONSTRAINT postings_accounts_differ CHECK (debit <> credit),
    CONSTRAINT postings_name_a_seller_for_a_sellers_account CHECK (
        (seller_id IS NOT NULL) = (debit IN ('seller_pending', 'seller_available')
            OR credit IN ('seller_pending', 'seller_available')))
);
-- What the capture of a suborder posted, which its refund reverses.
CREATE INDEX postings_by_suborder ON ledger.postings (tenant_id, suborder_id);
-- The two halves of a balance.
CREATE INDEX postings_by_debit ON ledger.postings (tenant_id, debit, seller_id)
    INCLUDE (amount_minor);
CREATE INDEX postings_by_credit ON ledger.postings (tenant_id, credit, seller_id)
    INCLUDE (amount_minor);

-- A payout is requested until the provider says it sent the money or refused to; a refused one
-- posts nothing, and what the seller is owed is paid by a later one. number counts the seller's
-- payouts from 1: the statement that opens one numbers it after those it sees, so that one which
-- did not see an earlier payout (and so not that the money was sent) collides with it and opens
-- nothing.
CREATE TABLE ledger.payouts (
    tenant_id    bigint      NOT NULL,
    id           bigint      GENERATED ALWAYS AS IDENTITY,
    public_id    uuid        NOT NULL DEFAULT uuidv7(),
    seller_id    bigint      NOT NULL,
    number       bigint      NOT NULL CHECK (number > 0),
    amount_minor bigint      NOT NULL CHECK (amount_minor > 0),
    status       text        NOT NULL DEFAULT 'requested'
        CHECK (status IN ('requested', 'paid', 'failed')),
    created_at   timestamptz NOT NULL DEFAULT now(),
    updated_at   timestamptz NOT NULL DEFAULT now(),
    -- as payments.intents'
    attempted_at timestamptz NOT NULL DEFAULT statement_timestamp(),
    handbacks    smallint    NOT NULL DEFAULT 0 CHECK (handbacks BETWEEN 0 AND 8),
    PRIMARY KEY (tenant_id, id),
    UNIQUE (tenant_id, public_id),
    CONSTRAINT payouts_numbered_once UNIQUE (tenant_id, seller_id, number),
    FOREIGN KEY (tenant_id, seller_id) REFERENCES sellers.sellers (tenant_id, id)
);
GRANT UPDATE (status, updated_at) ON ledger.payouts TO marketplace_app, marketplace_operator;
GRANT UPDATE (attempted_at, handbacks) ON ledger.payouts TO marketplace_app;
-- Also what reconciliation reads, across the marketplaces and in a marketplace's scope. No index
-- holds attempted_at, which every attempt that records an answer sets, so that its updates can be
-- heap-only.
CREATE UNIQUE INDEX payouts_one_in_flight ON ledger.payouts (tenant_id, seller_id)
    WHERE status = 'requested';

-- Row-level security: see platform/migrations/001_tenant_context.sql.
ALTER TABLE ledger.terms ENABLE ROW LEVEL SECURITY, FORCE ROW LEVEL SECURITY,
    ALTER COLUMN tenant_id SET STATISTICS 0;
CREATE POLICY tenant_isolation ON ledger.terms
    USING (tenant_id = nullif(current_setting('app.tenant_id', true), '')::bigint);
ALTER TABLE ledger.journals ENABLE ROW LEVEL SECURITY, FORCE ROW LEVEL SECURITY,
    ALTER COLUMN tenant_id SET STATISTICS 0;
CREATE POLICY tenant_isolation ON ledger.journals
    USING (tenant_id = nullif(current_setting('app.tenant_id', true), '')::bigint);
ALTER TABLE ledger.postings ENABLE ROW LEVEL SECURITY, FORCE ROW LEVEL SECURITY,
    ALTER COLUMN tenant_id SET STATISTICS 0;
CREATE POLICY tenant_isolation ON ledger.postings
    USING (tenant_id = nullif(current_setting('app.tenant_id', true), '')::bigint);
ALTER TABLE ledger.payouts ENABLE ROW LEVEL SECURITY, FORCE ROW LEVEL SECURITY,
    ALTER COLUMN tenant_id SET STATISTICS 0;
CREATE POLICY tenant_isolation ON ledger.payouts
    USING (tenant_id = nullif(current_setting('app.tenant_id', true), '')::bigint);
