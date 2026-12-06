-- The lock of a check that must see what committed while it waited.
--
-- A rule that reads other rows to decide (no more than so many children, no cycle, no overlap
-- that a constraint cannot express) is only sound when the writers it concerns take turns: the
-- check of the second then runs after the first committed, and sees it. Writers take turns on an
-- advisory lock held to the end of the transaction, and the check needs READ COMMITTED, where
-- every statement takes a fresh snapshot once the lock is granted. Under any other isolation level
-- the snapshot predates the wait, so the check would pass against a stale picture: it fails with a
-- serialization failure instead, which a retry policy re-runs on a fresh snapshot (SQLSTATE
-- 40001). p_what names the rule, p_key what it is about (a tenant, a product).
CREATE FUNCTION platform.lock_for_check(p_what text, p_key bigint) RETURNS void
    LANGUAGE plpgsql
    AS $$
BEGIN
    PERFORM pg_advisory_xact_lock(hashtextextended(p_what, p_key));
    IF current_setting('transaction_isolation') <> 'read committed' THEN
        RAISE EXCEPTION '% need READ COMMITTED: the check must see what committed while it waited',
            p_what USING ERRCODE = 'serialization_failure';
    END IF;
END
$$;
