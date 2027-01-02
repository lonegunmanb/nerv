CREATE TABLE IF NOT EXISTS actor_state (
    actor_type TEXT NOT NULL,
    actor_id   TEXT NOT NULL,
    state_key  TEXT NOT NULL,
    value_json BLOB NOT NULL,
    updated_at INTEGER NOT NULL,
    PRIMARY KEY (actor_type, actor_id, state_key)
);

CREATE TABLE IF NOT EXISTS collector_cursors (
    collector_id TEXT PRIMARY KEY,
    cursor_value TEXT NOT NULL,
    updated_at   INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS managed_units (
    unit_id       TEXT PRIMARY KEY,
    plan_revision TEXT NOT NULL,
    source_path   TEXT NOT NULL,
    status        TEXT NOT NULL,
    retire_reason TEXT NOT NULL DEFAULT '',
    authz_epoch   INTEGER NOT NULL,
    created_at    INTEGER NOT NULL,
    updated_at    INTEGER NOT NULL,
    archived_at   INTEGER,
    dir_path      TEXT NOT NULL DEFAULT '/',
    visibility    TEXT NOT NULL DEFAULT ''
);

CREATE TABLE IF NOT EXISTS actor_reminders (
    actor_type TEXT NOT NULL,
    actor_id   TEXT NOT NULL,
    name       TEXT NOT NULL,
    due_at     INTEGER NOT NULL,
    tick_gen   INTEGER NOT NULL DEFAULT 0,
    updated_at INTEGER NOT NULL,
    PRIMARY KEY (actor_type, actor_id, name)
);

CREATE INDEX IF NOT EXISTS idx_actor_reminders_due ON actor_reminders (due_at);

CREATE TABLE IF NOT EXISTS nerv_directories (
    path        TEXT PRIMARY KEY,
    visibility  TEXT NOT NULL,
    vault_fence INTEGER NOT NULL DEFAULT 0,
    created_at  INTEGER NOT NULL,
    updated_at  INTEGER NOT NULL,
    archived_at INTEGER
);

CREATE TABLE IF NOT EXISTS nerv_directory_grants (
    dir_path       TEXT NOT NULL,
    principal_type TEXT NOT NULL,
    principal_id   TEXT NOT NULL,
    role           TEXT NOT NULL,
    created_at     INTEGER NOT NULL,
    PRIMARY KEY (dir_path, principal_type, principal_id)
);

INSERT OR IGNORE INTO nerv_directories (path, visibility, vault_fence, created_at, updated_at)
VALUES ('/', 'internal', 0, CAST(unixepoch('now', 'subsec') * 1000000 AS INTEGER), CAST(unixepoch('now', 'subsec') * 1000000 AS INTEGER));
