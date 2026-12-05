CREATE TABLE IF NOT EXISTS members (
    id        INTEGER PRIMARY KEY,
    org_id    INTEGER NOT NULL,
    name      TEXT    NOT NULL,
    email     TEXT    NOT NULL,
    role      TEXT    NOT NULL,
    status    TEXT    NOT NULL,
    joined_at INTEGER NOT NULL -- Unix seconds
);

-- The default sort, within one organization.
CREATE INDEX IF NOT EXISTS members_by_name ON members (org_id, name, joined_at, id);
