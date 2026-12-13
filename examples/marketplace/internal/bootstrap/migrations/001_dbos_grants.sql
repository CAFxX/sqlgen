-- What the application's role may do with DBOS's schema, which dbos.Migrate created just before
-- (bootstrap.Migrate). Exactly what a checkout's hand-over and a notification's wake-up (DBOS's SQL
-- client functions dbos.enqueue_workflow and dbos.send_message run with their caller's privileges)
-- and a worker (internal/payflow) need, not what dbos.Migrate would grant to
-- an application role (every privilege on every table). No row-level security: DBOS's tables hold
-- the ids a workflow is told and, of a payment, the work item of its next attempt (its state,
-- amount and window, sealed: payments.ItemKey). A DBOS upgrade that needs more adds a migration.
REVOKE EXECUTE ON ALL FUNCTIONS IN SCHEMA dbos FROM PUBLIC;
GRANT USAGE ON SCHEMA dbos TO marketplace_app;
GRANT EXECUTE ON FUNCTION dbos.enqueue_workflow(text, text, json[], json, text, text, text, text,
    bigint, bigint, text, int, text, text, text, bigint, text) TO marketplace_app;
GRANT EXECUTE ON FUNCTION dbos.send_message(text, json, text, text) TO marketplace_app;
GRANT SELECT ON dbos.dbos_migrations, dbos.workflow_schedules TO marketplace_app;
GRANT SELECT, INSERT, UPDATE ON dbos.workflow_status, dbos.workflow_output,
    dbos.application_versions, dbos.queues, dbos.notifications TO marketplace_app;
GRANT SELECT, INSERT ON dbos.workflow_input, dbos.operation_outputs TO marketplace_app;
