CREATE TABLE IF NOT EXISTS actor_state (
    actor_type TEXT NOT NULL,
    actor_id   TEXT NOT NULL,
    state_key  TEXT NOT NULL,
    value_json BYTEA NOT NULL,
    updated_at BIGINT NOT NULL,
    PRIMARY KEY (actor_type, actor_id, state_key)
);

CREATE TABLE IF NOT EXISTS collector_cursors (
    collector_id TEXT PRIMARY KEY,
    cursor_value BYTEA NOT NULL,
    updated_at   BIGINT NOT NULL
);

CREATE TABLE IF NOT EXISTS managed_units (
    unit_id       TEXT PRIMARY KEY,
    plan_revision TEXT NOT NULL,
    source_path   TEXT NOT NULL,
    status        TEXT NOT NULL,
    retire_reason TEXT NOT NULL DEFAULT '',
    authz_epoch   BIGINT NOT NULL,
    created_at    BIGINT NOT NULL,
    updated_at    BIGINT NOT NULL,
    archived_at   BIGINT,
    dir_path      TEXT NOT NULL DEFAULT '/',
    visibility    TEXT NOT NULL DEFAULT ''
);

CREATE TABLE IF NOT EXISTS actor_reminders (
    actor_type TEXT NOT NULL,
    actor_id   TEXT NOT NULL,
    name       TEXT NOT NULL,
    due_at     BIGINT NOT NULL,
    tick_gen   BIGINT NOT NULL DEFAULT 0,
    updated_at BIGINT NOT NULL,
    PRIMARY KEY (actor_type, actor_id, name)
);

CREATE INDEX IF NOT EXISTS idx_actor_reminders_due ON actor_reminders (due_at);

CREATE TABLE IF NOT EXISTS nerv_directories (
    path        TEXT PRIMARY KEY,
    visibility  TEXT NOT NULL,
    vault_fence BOOLEAN NOT NULL DEFAULT FALSE,
    created_at  BIGINT NOT NULL,
    updated_at  BIGINT NOT NULL,
    archived_at BIGINT
);

CREATE TABLE IF NOT EXISTS nerv_directory_grants (
    dir_path       TEXT NOT NULL,
    principal_type TEXT NOT NULL,
    principal_id   TEXT NOT NULL,
    role           TEXT NOT NULL,
    created_at     BIGINT NOT NULL,
    PRIMARY KEY (dir_path, principal_type, principal_id)
);

INSERT INTO nerv_directories (path, visibility, vault_fence, created_at, updated_at)
VALUES ('/', 'internal', FALSE, CAST(EXTRACT(EPOCH FROM NOW()) * 1000000 AS BIGINT), CAST(EXTRACT(EPOCH FROM NOW()) * 1000000 AS BIGINT))
ON CONFLICT (path) DO NOTHING;
