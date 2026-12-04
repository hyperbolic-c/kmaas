package sqlstore

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/sangfor/maas/pkg/api"
	dpcontroller "github.com/sangfor/maas/pkg/deviceplugin/controller"
	dpmanager "github.com/sangfor/maas/pkg/deviceplugin/manager"
	"github.com/sangfor/maas/pkg/deviceplugin/state"
)

var (
	_ dpcontroller.Store           = (*Store)(nil)
	_ dpmanager.DesiredStateSource = (*Store)(nil)
	_ dpmanager.ObservedStateSink  = (*Store)(nil)
	_ dpmanager.PluginStatusSink   = (*Store)(nil)
	_ dpmanager.StateHydrator      = (*Store)(nil)
)

// SchemaSQL is the reference PostgreSQL DDL matching deploy/sql/device_plugin_schema.sql.
const SchemaSQL = `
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
`

// Store is a reference PostgreSQL adapter built purely on Go's standard library database/sql
// (zero third-party ORM or driver dependency). Host frameworks may pass any *sql.DB opened
// with pgx/v5/stdlib, lib/pq, or their internal PG driver.
type Store struct {
	db *sql.DB
}

// New constructs a PostgreSQL Store backed by db.
func New(db *sql.DB) (*Store, error) {
	if db == nil {
		return nil, errors.New("sqlstore: db is required")
	}
	return &Store{db: db}, nil
}

// EnsureSchema creates the reference tables and indexes if they do not exist.
func (s *Store) EnsureSchema(ctx context.Context) error {
	_, err := s.db.ExecContext(ctx, SchemaSQL)
	return err
}

// --- Controller DesiredStateStore ---

func (s *Store) UpsertClusterConfig(ctx context.Context, clusterID string, patch dpcontroller.ClusterConfigPatch) (string, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return "", fmt.Errorf("begin tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	cur, err := loadClusterDesiredTx(ctx, tx, clusterID)
	if err != nil {
		return "", err
	}
	if cur == nil {
		cur = &api.ClusterDesiredState{ClusterID: clusterID}
	}
	if patch.PassthroughBootstrap != nil {
		cp := *patch.PassthroughBootstrap
		cur.PassthroughBootstrap = &cp
	}
	if patch.PluginUpgrade != nil {
		cp := *patch.PluginUpgrade
		cur.PluginUpgrade = &cp
	}
	if patch.DeviceStack != nil {
		cp := *patch.DeviceStack
		cur.DeviceStack = &cp
	}
	if len(patch.Extensions) > 0 {
		if cur.Extensions == nil {
			cur.Extensions = make(map[string]json.RawMessage, len(patch.Extensions))
		}
		for k, v := range patch.Extensions {
			cur.Extensions[k] = append(json.RawMessage(nil), v...)
		}
	}

	tasks, err := loadNodeTasksTx(ctx, tx, clusterID)
	if err != nil {
		return "", err
	}
	cur.NodeGPUModeTasks = tasks
	cur.Revision = cur.ComputeRevision()
	cur.UpdatedAt = time.Now().UTC()

	if err := upsertClusterDesiredRowTx(ctx, tx, cur); err != nil {
		return "", err
	}
	if err := tx.Commit(); err != nil {
		return "", fmt.Errorf("commit cluster desired config: %w", err)
	}
	return cur.Revision, nil
}

func (s *Store) UpsertNodeSwitchTask(ctx context.Context, clusterID string, req api.SwitchRequest) (string, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return "", fmt.Errorf("begin tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	var vgpuRaw []byte
	if req.VGPUConfig != nil {
		vgpuRaw, err = json.Marshal(req.VGPUConfig)
		if err != nil {
			return "", fmt.Errorf("marshal vgpuConfig: %w", err)
		}
	}
	var cordon sql.NullBool
	if req.CordonDuringSwitch != nil {
		cordon = sql.NullBool{Bool: *req.CordonDuringSwitch, Valid: true}
	}
	now := time.Now().UTC()
	_, err = tx.ExecContext(ctx, `
		INSERT INTO maas_dp_node_switch_desired
			(cluster_id, node_name, task_id, vendor, target_mode, uninstall_strategy, cordon_during_switch, vgpu_config, mode_config, updated_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
		ON CONFLICT (cluster_id, node_name) DO UPDATE SET
			task_id              = EXCLUDED.task_id,
			vendor               = EXCLUDED.vendor,
			target_mode          = EXCLUDED.target_mode,
			uninstall_strategy   = EXCLUDED.uninstall_strategy,
			cordon_during_switch = EXCLUDED.cordon_during_switch,
			vgpu_config          = EXCLUDED.vgpu_config,
			mode_config          = EXCLUDED.mode_config,
			updated_at           = EXCLUDED.updated_at
	`, clusterID, req.NodeName, req.TaskID, string(req.EffectiveVendor()), string(req.TargetMode), string(req.UninstallStrategy), cordon, nullableBytes(vgpuRaw), nullableBytes(req.ModeConfig), now)
	if err != nil {
		return "", fmt.Errorf("upsert node switch desired: %w", err)
	}

	cur, err := loadClusterDesiredTx(ctx, tx, clusterID)
	if err != nil {
		return "", err
	}
	if cur == nil {
		cur = &api.ClusterDesiredState{ClusterID: clusterID}
	}
	tasks, err := loadNodeTasksTx(ctx, tx, clusterID)
	if err != nil {
		return "", err
	}
	cur.NodeGPUModeTasks = tasks
	cur.Revision = cur.ComputeRevision()
	cur.UpdatedAt = now
	if err := upsertClusterDesiredRowTx(ctx, tx, cur); err != nil {
		return "", err
	}

	if err := tx.Commit(); err != nil {
		return "", fmt.Errorf("commit node switch task: %w", err)
	}
	return cur.Revision, nil
}

func (s *Store) DeleteNodeSwitchTask(ctx context.Context, clusterID, nodeName string) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	if _, err := tx.ExecContext(ctx, `
		DELETE FROM maas_dp_node_switch_desired WHERE cluster_id = $1 AND node_name = $2
	`, clusterID, nodeName); err != nil {
		return fmt.Errorf("delete node switch desired: %w", err)
	}

	cur, err := loadClusterDesiredTx(ctx, tx, clusterID)
	if err != nil {
		return err
	}
	if cur != nil {
		tasks, err := loadNodeTasksTx(ctx, tx, clusterID)
		if err != nil {
			return err
		}
		cur.NodeGPUModeTasks = tasks
		cur.Revision = cur.ComputeRevision()
		cur.UpdatedAt = time.Now().UTC()
		if err := upsertClusterDesiredRowTx(ctx, tx, cur); err != nil {
			return err
		}
	}

	return tx.Commit()
}

func (s *Store) GetClusterDesiredState(ctx context.Context, clusterID string) (*api.ClusterDesiredState, error) {
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return nil, fmt.Errorf("begin read tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	cur, err := loadClusterDesiredTx(ctx, tx, clusterID)
	if err != nil {
		return nil, err
	}
	tasks, err := loadNodeTasksTx(ctx, tx, clusterID)
	if err != nil {
		return nil, err
	}
	if cur == nil && len(tasks) == 0 {
		return nil, nil
	}
	if cur == nil {
		cur = &api.ClusterDesiredState{ClusterID: clusterID}
	}
	cur.NodeGPUModeTasks = tasks
	if cur.Revision == "" {
		cur.Revision = cur.ComputeRevision()
	}
	return cur, nil
}

// --- Manager DesiredStateSource ---

func (s *Store) PullDesiredState(ctx context.Context, clusterID string, lastRevision string) (*api.ClusterDesiredState, bool, error) {
	if lastRevision != "" {
		var rev string
		err := s.db.QueryRowContext(ctx, `
			SELECT revision FROM maas_dp_cluster_desired WHERE cluster_id = $1
		`, clusterID).Scan(&rev)
		if err == nil && rev == lastRevision {
			return nil, false, nil
		}
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return nil, false, fmt.Errorf("check desired revision: %w", err)
		}
	}

	desired, err := s.GetClusterDesiredState(ctx, clusterID)
	if err != nil || desired == nil {
		return nil, false, err
	}
	if lastRevision != "" && desired.Revision == lastRevision {
		return nil, false, nil
	}
	return desired, true, nil
}

// --- ObservedStateStore & ObservedStateSink ---

func (s *Store) SaveClusterObserved(ctx context.Context, status api.ClusterObservedStatus) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	cur, err := loadClusterObservedTx(ctx, tx, status.ClusterID)
	if err != nil {
		return err
	}
	if cur == nil {
		cur = &api.ClusterObservedStatus{ClusterID: status.ClusterID}
	}
	if status.ObservedRevision != "" {
		cur.ObservedRevision = status.ObservedRevision
	}
	if status.PassthroughBootstrap != nil {
		incoming := *status.PassthroughBootstrap
		var prev api.PassthroughBootstrapStatus
		hasPrev := cur.PassthroughBootstrap != nil
		if hasPrev {
			prev = *cur.PassthroughBootstrap
		}
		if state.ShouldAcceptBootstrapStatus(prev, hasPrev, incoming) {
			if incoming.UpdatedAt.IsZero() {
				incoming.UpdatedAt = time.Now().UTC()
			}
			cur.PassthroughBootstrap = &incoming
		}
	}
	if status.PluginUpgrade != nil {
		incoming := *status.PluginUpgrade
		var prev api.PluginUpgradeStatus
		hasPrev := cur.PluginUpgrade != nil
		if hasPrev {
			prev = *cur.PluginUpgrade
		}
		if state.ShouldAcceptUpgradeStatus(prev, hasPrev, incoming) {
			if incoming.UpdatedAt.IsZero() {
				incoming.UpdatedAt = time.Now().UTC()
			}
			cur.PluginUpgrade = &incoming
		}
	}
	if len(status.Extensions) > 0 {
		if cur.Extensions == nil {
			cur.Extensions = make(map[string]json.RawMessage, len(status.Extensions))
		}
		for k, v := range status.Extensions {
			cur.Extensions[k] = append(json.RawMessage(nil), v...)
		}
	}
	cur.UpdatedAt = time.Now().UTC()

	var bootRaw, upgRaw, extRaw []byte
	var bootInst string
	var bootSeq int64
	if cur.PassthroughBootstrap != nil {
		bootRaw, err = json.Marshal(cur.PassthroughBootstrap)
		if err != nil {
			return fmt.Errorf("marshal bootstrap status: %w", err)
		}
		bootInst = cur.PassthroughBootstrap.InstanceID
		bootSeq = int64(cur.PassthroughBootstrap.Sequence)
	}
	if cur.PluginUpgrade != nil {
		upgRaw, err = json.Marshal(cur.PluginUpgrade)
		if err != nil {
			return fmt.Errorf("marshal upgrade status: %w", err)
		}
	}
	if len(cur.Extensions) > 0 {
		extRaw, err = json.Marshal(cur.Extensions)
		if err != nil {
			return fmt.Errorf("marshal observed extensions: %w", err)
		}
	}

	_, err = tx.ExecContext(ctx, `
		INSERT INTO maas_dp_cluster_observed
			(cluster_id, observed_revision, bootstrap_status, bootstrap_instance, bootstrap_seq, upgrade_status, extensions, updated_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
		ON CONFLICT (cluster_id) DO UPDATE SET
			observed_revision  = EXCLUDED.observed_revision,
			bootstrap_status   = EXCLUDED.bootstrap_status,
			bootstrap_instance = EXCLUDED.bootstrap_instance,
			bootstrap_seq      = EXCLUDED.bootstrap_seq,
			upgrade_status     = EXCLUDED.upgrade_status,
			extensions         = EXCLUDED.extensions,
			updated_at         = EXCLUDED.updated_at
	`, cur.ClusterID, cur.ObservedRevision, nullableBytes(bootRaw), bootInst, bootSeq, nullableBytes(upgRaw), nullableBytes(extRaw), cur.UpdatedAt)
	if err != nil {
		return fmt.Errorf("upsert cluster observed: %w", err)
	}
	return tx.Commit()
}

func (s *Store) GetClusterObserved(ctx context.Context, clusterID string) (*api.ClusterObservedStatus, error) {
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback() }()
	return loadClusterObservedTx(ctx, tx, clusterID)
}

func (s *Store) SaveNodeSwitchStatus(ctx context.Context, status api.SwitchStatus) error {
	return s.saveSwitchStatus(ctx, status, false)
}

func (s *Store) SaveDispatchedNodeSwitchStatus(ctx context.Context, status api.SwitchStatus) error {
	return s.saveSwitchStatus(ctx, status, true)
}

func (s *Store) saveSwitchStatus(ctx context.Context, status api.SwitchStatus, dispatched bool) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	var prevRaw []byte
	err = tx.QueryRowContext(ctx, `
		SELECT switch_status FROM maas_dp_node_observed
		WHERE cluster_id = $1 AND node_name = $2
		FOR UPDATE
	`, status.ClusterID, status.NodeName).Scan(&prevRaw)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return fmt.Errorf("select existing node switch status: %w", err)
	}

	var prev api.SwitchStatus
	hasPrev := len(prevRaw) > 0
	if hasPrev {
		if uErr := json.Unmarshal(prevRaw, &prev); uErr != nil {
			return fmt.Errorf("unmarshal existing node switch status: %w", uErr)
		}
	}

	if dispatched {
		if !state.ShouldAcceptDispatchedSwitchStatus(prev, hasPrev, status) {
			return nil
		}
	} else {
		if !state.ShouldAcceptSwitchStatus(prev, hasPrev, status) {
			return nil
		}
	}

	if status.UpdatedAt.IsZero() {
		status.UpdatedAt = time.Now().UTC()
	}
	raw, err := json.Marshal(status)
	if err != nil {
		return fmt.Errorf("marshal switch status: %w", err)
	}
	now := time.Now().UTC()
	_, err = tx.ExecContext(ctx, `
		INSERT INTO maas_dp_node_observed
			(cluster_id, node_name, switch_task_id, switch_phase, switch_status, switch_updated_at, updated_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7)
		ON CONFLICT (cluster_id, node_name) DO UPDATE SET
			switch_task_id    = EXCLUDED.switch_task_id,
			switch_phase      = EXCLUDED.switch_phase,
			switch_status     = EXCLUDED.switch_status,
			switch_updated_at = EXCLUDED.switch_updated_at,
			updated_at        = EXCLUDED.updated_at
	`, status.ClusterID, status.NodeName, status.TaskID, string(status.Phase), raw, status.UpdatedAt, now)
	if err != nil {
		return fmt.Errorf("upsert node switch status: %w", err)
	}
	return tx.Commit()
}

func (s *Store) GetNodeSwitchStatus(ctx context.Context, clusterID, nodeName string) (*api.SwitchStatus, error) {
	var raw []byte
	err := s.db.QueryRowContext(ctx, `
		SELECT switch_status FROM maas_dp_node_observed
		WHERE cluster_id = $1 AND node_name = $2
	`, clusterID, nodeName).Scan(&raw)
	if errors.Is(err, sql.ErrNoRows) || len(raw) == 0 {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("get node switch status: %w", err)
	}
	var st api.SwitchStatus
	if err := json.Unmarshal(raw, &st); err != nil {
		return nil, fmt.Errorf("unmarshal node switch status: %w", err)
	}
	return &st, nil
}

func (s *Store) ListNodeSwitchStatuses(ctx context.Context, clusterID string) ([]api.SwitchStatus, error) {
	rows, err := s.db.QueryContext(ctx, `
		SELECT switch_status FROM maas_dp_node_observed
		WHERE cluster_id = $1 AND switch_status IS NOT NULL
		ORDER BY node_name ASC
	`, clusterID)
	if err != nil {
		return nil, fmt.Errorf("list node switch statuses: %w", err)
	}
	defer rows.Close()

	var out []api.SwitchStatus
	for rows.Next() {
		var raw []byte
		if err := rows.Scan(&raw); err != nil {
			return nil, err
		}
		if len(raw) == 0 {
			continue
		}
		var st api.SwitchStatus
		if err := json.Unmarshal(raw, &st); err != nil {
			return nil, err
		}
		out = append(out, st)
	}
	return out, rows.Err()
}

// LoadNodeSwitchStatuses implements dpmanager.StateHydrator.
func (s *Store) LoadNodeSwitchStatuses(ctx context.Context, clusterID string) ([]api.SwitchStatus, error) {
	return s.ListNodeSwitchStatuses(ctx, clusterID)
}

func (s *Store) SaveNodeDeviceStack(ctx context.Context, status api.NodeDeviceStackStatus) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	var prevRaw []byte
	err = tx.QueryRowContext(ctx, `
		SELECT device_stack_status FROM maas_dp_node_observed
		WHERE cluster_id = $1 AND node_name = $2
		FOR UPDATE
	`, status.ClusterID, status.NodeName).Scan(&prevRaw)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return fmt.Errorf("select existing device stack status: %w", err)
	}

	var prev api.NodeDeviceStackStatus
	hasPrev := len(prevRaw) > 0
	if hasPrev {
		if uErr := json.Unmarshal(prevRaw, &prev); uErr != nil {
			return fmt.Errorf("unmarshal existing device stack status: %w", uErr)
		}
	}
	if !state.ShouldAcceptNodeDeviceStackStatus(prev, hasPrev, status) {
		return nil
	}
	if status.UpdatedAt.IsZero() {
		status.UpdatedAt = time.Now().UTC()
	}
	raw, err := json.Marshal(status)
	if err != nil {
		return fmt.Errorf("marshal device stack status: %w", err)
	}
	now := time.Now().UTC()
	_, err = tx.ExecContext(ctx, `
		INSERT INTO maas_dp_node_observed
			(cluster_id, node_name, device_stack_status, device_stack_updated_at, updated_at)
		VALUES ($1, $2, $3, $4, $5)
		ON CONFLICT (cluster_id, node_name) DO UPDATE SET
			device_stack_status     = EXCLUDED.device_stack_status,
			device_stack_updated_at = EXCLUDED.device_stack_updated_at,
			updated_at              = EXCLUDED.updated_at
	`, status.ClusterID, status.NodeName, raw, status.UpdatedAt, now)
	if err != nil {
		return fmt.Errorf("upsert node device stack status: %w", err)
	}
	return tx.Commit()
}

func (s *Store) GetNodeDeviceStack(ctx context.Context, clusterID, nodeName string) (*api.NodeDeviceStackStatus, error) {
	var raw []byte
	err := s.db.QueryRowContext(ctx, `
		SELECT device_stack_status FROM maas_dp_node_observed
		WHERE cluster_id = $1 AND node_name = $2
	`, clusterID, nodeName).Scan(&raw)
	if errors.Is(err, sql.ErrNoRows) || len(raw) == 0 {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("get node device stack status: %w", err)
	}
	var st api.NodeDeviceStackStatus
	if err := json.Unmarshal(raw, &st); err != nil {
		return nil, fmt.Errorf("unmarshal node device stack status: %w", err)
	}
	return &st, nil
}

func (s *Store) ListNodeDeviceStacks(ctx context.Context, clusterID string) ([]api.NodeDeviceStackStatus, error) {
	rows, err := s.db.QueryContext(ctx, `
		SELECT device_stack_status FROM maas_dp_node_observed
		WHERE cluster_id = $1 AND device_stack_status IS NOT NULL
		ORDER BY node_name ASC
	`, clusterID)
	if err != nil {
		return nil, fmt.Errorf("list node device stacks: %w", err)
	}
	defer rows.Close()

	var out []api.NodeDeviceStackStatus
	for rows.Next() {
		var raw []byte
		if err := rows.Scan(&raw); err != nil {
			return nil, err
		}
		if len(raw) == 0 {
			continue
		}
		var st api.NodeDeviceStackStatus
		if err := json.Unmarshal(raw, &st); err != nil {
			return nil, err
		}
		out = append(out, st)
	}
	return out, rows.Err()
}

// --- Manager ObservedStateSink convenience methods ---

func (s *Store) ReportPassthroughBootstrap(ctx context.Context, status api.PassthroughBootstrapStatus) error {
	cp := status
	return s.SaveClusterObserved(ctx, api.ClusterObservedStatus{
		ClusterID:            status.ClusterID,
		PassthroughBootstrap: &cp,
		UpdatedAt:            status.UpdatedAt,
	})
}

func (s *Store) ReportPluginUpgrade(ctx context.Context, status api.PluginUpgradeStatus) error {
	cp := status
	return s.SaveClusterObserved(ctx, api.ClusterObservedStatus{
		ClusterID:     status.ClusterID,
		PluginUpgrade: &cp,
		UpdatedAt:     status.UpdatedAt,
	})
}

func (s *Store) ReportNodeSwitchStatus(ctx context.Context, status api.SwitchStatus) error {
	return s.SaveNodeSwitchStatus(ctx, status)
}

func (s *Store) ReportNodeDeviceStack(ctx context.Context, status api.NodeDeviceStackStatus) error {
	return s.SaveNodeDeviceStack(ctx, status)
}

// ReportPluginStatus implements dpmanager.PluginStatusSink.
func (s *Store) ReportPluginStatus(ctx context.Context, record api.PluginStatusRecord) error {
	return s.SaveClusterObserved(ctx, api.ClusterObservedStatus{
		ClusterID: record.ClusterID,
		Extensions: map[string]json.RawMessage{
			record.StorageKey(): append(json.RawMessage(nil), record.Payload...),
		},
		UpdatedAt: record.UpdatedAt,
	})
}

// --- SQL tx helpers ---

func loadClusterDesiredTx(ctx context.Context, tx *sql.Tx, clusterID string) (*api.ClusterDesiredState, error) {
	var (
		rev       string
		passRaw   []byte
		upgRaw    []byte
		stackRaw  []byte
		extRaw    []byte
		updatedAt time.Time
	)
	err := tx.QueryRowContext(ctx, `
		SELECT revision, passthrough_spec, upgrade_spec, device_stack_spec, extensions, updated_at
		FROM maas_dp_cluster_desired
		WHERE cluster_id = $1
	`, clusterID).Scan(&rev, &passRaw, &upgRaw, &stackRaw, &extRaw, &updatedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("query cluster desired: %w", err)
	}

	out := &api.ClusterDesiredState{
		ClusterID: clusterID,
		Revision:  rev,
		UpdatedAt: updatedAt.UTC(),
	}
	if len(passRaw) > 0 {
		var p api.PassthroughBootstrapSpec
		if err := json.Unmarshal(passRaw, &p); err != nil {
			return nil, fmt.Errorf("unmarshal passthrough_spec: %w", err)
		}
		out.PassthroughBootstrap = &p
	}
	if len(upgRaw) > 0 {
		var u api.PluginUpgradeSpec
		if err := json.Unmarshal(upgRaw, &u); err != nil {
			return nil, fmt.Errorf("unmarshal upgrade_spec: %w", err)
		}
		out.PluginUpgrade = &u
	}
	if len(stackRaw) > 0 {
		var d api.DeviceStackConfig
		if err := json.Unmarshal(stackRaw, &d); err != nil {
			return nil, fmt.Errorf("unmarshal device_stack_spec: %w", err)
		}
		out.DeviceStack = &d
	}
	if len(extRaw) > 0 {
		var ext map[string]json.RawMessage
		if err := json.Unmarshal(extRaw, &ext); err != nil {
			return nil, fmt.Errorf("unmarshal desired extensions: %w", err)
		}
		out.Extensions = ext
	}
	return out, nil
}

func loadNodeTasksTx(ctx context.Context, tx *sql.Tx, clusterID string) ([]api.SwitchRequest, error) {
	rows, err := tx.QueryContext(ctx, `
		SELECT node_name, task_id, vendor, target_mode, uninstall_strategy, cordon_during_switch, vgpu_config, mode_config
		FROM maas_dp_node_switch_desired
		WHERE cluster_id = $1
		ORDER BY node_name ASC
	`, clusterID)
	if err != nil {
		return nil, fmt.Errorf("query node switch desired: %w", err)
	}
	defer rows.Close()

	var tasks []api.SwitchRequest
	for rows.Next() {
		var (
			nodeName string
			taskID   string
			vendor   string
			mode     string
			strategy string
			cordon   sql.NullBool
			vgpuRaw  []byte
			modeRaw  []byte
		)
		if err := rows.Scan(&nodeName, &taskID, &vendor, &mode, &strategy, &cordon, &vgpuRaw, &modeRaw); err != nil {
			return nil, err
		}
		req := api.SwitchRequest{
			TaskID:            taskID,
			ClusterID:         clusterID,
			NodeName:          nodeName,
			Vendor:            api.AcceleratorVendor(vendor),
			TargetMode:        api.GPUMode(mode),
			UninstallStrategy: api.UninstallStrategy(strategy),
		}
		if cordon.Valid {
			v := cordon.Bool
			req.CordonDuringSwitch = &v
		}
		if len(vgpuRaw) > 0 {
			var vc api.VGPUConfig
			if err := json.Unmarshal(vgpuRaw, &vc); err != nil {
				return nil, fmt.Errorf("unmarshal vgpu_config for node %q: %w", nodeName, err)
			}
			req.VGPUConfig = &vc
		}
		if len(modeRaw) > 0 {
			req.ModeConfig = append(json.RawMessage(nil), modeRaw...)
		}
		tasks = append(tasks, req)
	}
	return tasks, rows.Err()
}

func upsertClusterDesiredRowTx(ctx context.Context, tx *sql.Tx, desired *api.ClusterDesiredState) error {
	var (
		passRaw  []byte
		upgRaw   []byte
		stackRaw []byte
		extRaw   []byte
		err      error
	)
	if desired.PassthroughBootstrap != nil {
		passRaw, err = json.Marshal(desired.PassthroughBootstrap)
		if err != nil {
			return fmt.Errorf("marshal passthrough_spec: %w", err)
		}
	}
	if desired.PluginUpgrade != nil {
		upgRaw, err = json.Marshal(desired.PluginUpgrade)
		if err != nil {
			return fmt.Errorf("marshal upgrade_spec: %w", err)
		}
	}
	if desired.DeviceStack != nil {
		stackRaw, err = json.Marshal(desired.DeviceStack)
		if err != nil {
			return fmt.Errorf("marshal device_stack_spec: %w", err)
		}
	}
	if len(desired.Extensions) > 0 {
		extRaw, err = json.Marshal(desired.Extensions)
		if err != nil {
			return fmt.Errorf("marshal desired extensions: %w", err)
		}
	}
	_, err = tx.ExecContext(ctx, `
		INSERT INTO maas_dp_cluster_desired
			(cluster_id, revision, passthrough_spec, upgrade_spec, device_stack_spec, extensions, updated_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7)
		ON CONFLICT (cluster_id) DO UPDATE SET
			revision          = EXCLUDED.revision,
			passthrough_spec  = EXCLUDED.passthrough_spec,
			upgrade_spec      = EXCLUDED.upgrade_spec,
			device_stack_spec = EXCLUDED.device_stack_spec,
			extensions        = EXCLUDED.extensions,
			updated_at        = EXCLUDED.updated_at
	`, desired.ClusterID, desired.Revision, nullableBytes(passRaw), nullableBytes(upgRaw), nullableBytes(stackRaw), nullableBytes(extRaw), desired.UpdatedAt)
	if err != nil {
		return fmt.Errorf("upsert cluster desired: %w", err)
	}
	return nil
}

func loadClusterObservedTx(ctx context.Context, tx *sql.Tx, clusterID string) (*api.ClusterObservedStatus, error) {
	var (
		rev       string
		bootRaw   []byte
		upgRaw    []byte
		extRaw    []byte
		updatedAt time.Time
	)
	err := tx.QueryRowContext(ctx, `
		SELECT observed_revision, bootstrap_status, upgrade_status, extensions, updated_at
		FROM maas_dp_cluster_observed
		WHERE cluster_id = $1
	`, clusterID).Scan(&rev, &bootRaw, &upgRaw, &extRaw, &updatedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("query cluster observed: %w", err)
	}
	out := &api.ClusterObservedStatus{
		ClusterID:        clusterID,
		ObservedRevision: rev,
		UpdatedAt:        updatedAt.UTC(),
	}
	if len(bootRaw) > 0 {
		var b api.PassthroughBootstrapStatus
		if err := json.Unmarshal(bootRaw, &b); err != nil {
			return nil, fmt.Errorf("unmarshal bootstrap_status: %w", err)
		}
		out.PassthroughBootstrap = &b
	}
	if len(upgRaw) > 0 {
		var u api.PluginUpgradeStatus
		if err := json.Unmarshal(upgRaw, &u); err != nil {
			return nil, fmt.Errorf("unmarshal upgrade_status: %w", err)
		}
		out.PluginUpgrade = &u
	}
	if len(extRaw) > 0 {
		var ext map[string]json.RawMessage
		if err := json.Unmarshal(extRaw, &ext); err != nil {
			return nil, fmt.Errorf("unmarshal observed extensions: %w", err)
		}
		out.Extensions = ext
	}
	return out, nil
}

func nullableBytes(b []byte) any {
	if len(b) == 0 {
		return nil
	}
	return b
}
