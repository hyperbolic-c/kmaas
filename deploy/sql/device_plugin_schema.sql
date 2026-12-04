-- Reference PostgreSQL schema for MaaS Device Plugin pluggable modules.
-- Management-cluster maas-controller writes desired tables and reads observed tables.
-- Compute-cluster maas-manager periodically pulls desired tables and upserts observed tables.

CREATE TABLE IF NOT EXISTS maas_dp_cluster_desired (
    cluster_id        TEXT PRIMARY KEY,
    revision          TEXT NOT NULL DEFAULT '',
    passthrough_spec  JSONB,
    upgrade_spec      JSONB,
    device_stack_spec JSONB,
    extensions        JSONB,
    updated_at        TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS maas_dp_node_switch_desired (
    cluster_id           TEXT NOT NULL,
    node_name            TEXT NOT NULL,
    task_id              TEXT NOT NULL,
    vendor               TEXT NOT NULL DEFAULT 'nvidia',
    target_mode          TEXT NOT NULL,
    uninstall_strategy   TEXT NOT NULL DEFAULT '',
    cordon_during_switch BOOLEAN,
    vgpu_config          JSONB,
    mode_config          JSONB,
    updated_at           TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (cluster_id, node_name)
);

CREATE INDEX IF NOT EXISTS idx_maas_dp_node_switch_desired_cluster
    ON maas_dp_node_switch_desired (cluster_id);

CREATE TABLE IF NOT EXISTS maas_dp_cluster_observed (
    cluster_id           TEXT PRIMARY KEY,
    observed_revision    TEXT NOT NULL DEFAULT '',
    bootstrap_status     JSONB,
    bootstrap_instance   TEXT NOT NULL DEFAULT '',
    bootstrap_seq        BIGINT NOT NULL DEFAULT 0,
    upgrade_status       JSONB,
    extensions           JSONB,
    updated_at           TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS maas_dp_node_observed (
    cluster_id              TEXT NOT NULL,
    node_name               TEXT NOT NULL,
    switch_task_id          TEXT NOT NULL DEFAULT '',
    switch_phase            TEXT NOT NULL DEFAULT '',
    switch_status           JSONB,
    switch_updated_at       TIMESTAMPTZ,
    device_stack_status     JSONB,
    device_stack_updated_at TIMESTAMPTZ,
    updated_at              TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (cluster_id, node_name)
);

CREATE INDEX IF NOT EXISTS idx_maas_dp_node_observed_cluster
    ON maas_dp_node_observed (cluster_id);
