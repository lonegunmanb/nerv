CREATE INDEX IF NOT EXISTS idx_managed_units_dir_status ON managed_units (dir_path, status);
CREATE INDEX IF NOT EXISTS idx_actor_state_type_actor ON actor_state (actor_type, actor_id);
