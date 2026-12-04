package sqlstore

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/sangfor/maas/pkg/api"
	dpcontroller "github.com/sangfor/maas/pkg/deviceplugin/controller"
)

// fakePGDriver is a minimal in-process database/sql/driver implementation used to verify
// sqlstore's SQL queries, transactions, JSONB encoding/decoding, revision short-circuiting,
// and out-of-order merge guards without requiring an external PostgreSQL binary.
type fakePGState struct {
	mu              sync.Mutex
	schemaExecuted  bool
	clusterDesired  map[string]fakeClusterDesiredRow
	nodeTasks       map[string]map[string]fakeNodeTaskRow
	clusterObserved map[string]fakeClusterObservedRow
	nodeObserved    map[string]map[string]fakeNodeObservedRow
}

type fakeClusterDesiredRow struct {
	rev       string
	passRaw   []byte
	upgRaw    []byte
	stackRaw  []byte
	extRaw    []byte
	updatedAt time.Time
}

type fakeNodeTaskRow struct {
	nodeName  string
	taskID    string
	vendor    string
	mode      string
	strategy  string
	cordon    any
	vgpuRaw   []byte
	modeRaw   []byte
	updatedAt time.Time
}

type fakeClusterObservedRow struct {
	obsRev    string
	bootRaw   []byte
	bootInst  string
	bootSeq   int64
	upgRaw    []byte
	extRaw    []byte
	updatedAt time.Time
}

type fakeNodeObservedRow struct {
	switchTaskID string
	switchPhase  string
	switchRaw    []byte
	stackRaw     []byte
	updatedAt    time.Time
}

type fakePGDriver struct {
	state *fakePGState
}

func (d *fakePGDriver) Open(string) (driver.Conn, error) {
	return &fakePGConn{state: d.state}, nil
}

type fakePGConn struct {
	state *fakePGState
}

func (c *fakePGConn) Prepare(string) (driver.Stmt, error) { return nil, driver.ErrSkip }
func (c *fakePGConn) Close() error                        { return nil }
func (c *fakePGConn) Begin() (driver.Tx, error)           { return fakePGTx{}, nil }
func (c *fakePGConn) BeginTx(context.Context, driver.TxOptions) (driver.Tx, error) {
	return fakePGTx{}, nil
}

type fakePGTx struct{}

func (fakePGTx) Commit() error   { return nil }
func (fakePGTx) Rollback() error { return nil }

func toBytes(v any) []byte {
	if v == nil {
		return nil
	}
	if b, ok := v.([]byte); ok {
		cp := make([]byte, len(b))
		copy(cp, b)
		return cp
	}
	return nil
}

func (c *fakePGConn) ExecContext(_ context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	c.state.mu.Lock()
	defer c.state.mu.Unlock()

	q := strings.TrimSpace(query)
	switch {
	case strings.Contains(q, "CREATE TABLE IF NOT EXISTS maas_dp_cluster_desired"):
		c.state.schemaExecuted = true
	case strings.Contains(q, "INSERT INTO maas_dp_cluster_desired"):
		cid := args[0].Value.(string)
		c.state.clusterDesired[cid] = fakeClusterDesiredRow{
			rev:       args[1].Value.(string),
			passRaw:   toBytes(args[2].Value),
			upgRaw:    toBytes(args[3].Value),
			stackRaw:  toBytes(args[4].Value),
			extRaw:    toBytes(args[5].Value),
			updatedAt: args[6].Value.(time.Time),
		}
	case strings.Contains(q, "INSERT INTO maas_dp_node_switch_desired"):
		cid := args[0].Value.(string)
		node := args[1].Value.(string)
		if c.state.nodeTasks[cid] == nil {
			c.state.nodeTasks[cid] = map[string]fakeNodeTaskRow{}
		}
		c.state.nodeTasks[cid][node] = fakeNodeTaskRow{
			nodeName:  node,
			taskID:    args[2].Value.(string),
			vendor:    args[3].Value.(string),
			mode:      args[4].Value.(string),
			strategy:  args[5].Value.(string),
			cordon:    args[6].Value,
			vgpuRaw:   toBytes(args[7].Value),
			modeRaw:   toBytes(args[8].Value),
			updatedAt: args[9].Value.(time.Time),
		}
	case strings.Contains(q, "DELETE FROM maas_dp_node_switch_desired"):
		cid := args[0].Value.(string)
		node := args[1].Value.(string)
		delete(c.state.nodeTasks[cid], node)
	case strings.Contains(q, "INSERT INTO maas_dp_cluster_observed"):
		cid := args[0].Value.(string)
		c.state.clusterObserved[cid] = fakeClusterObservedRow{
			obsRev:    args[1].Value.(string),
			bootRaw:   toBytes(args[2].Value),
			bootInst:  args[3].Value.(string),
			bootSeq:   args[4].Value.(int64),
			upgRaw:    toBytes(args[5].Value),
			extRaw:    toBytes(args[6].Value),
			updatedAt: args[7].Value.(time.Time),
		}
	case strings.Contains(q, "INSERT INTO maas_dp_node_observed") && strings.Contains(q, "switch_status"):
		cid := args[0].Value.(string)
		node := args[1].Value.(string)
		if c.state.nodeObserved[cid] == nil {
			c.state.nodeObserved[cid] = map[string]fakeNodeObservedRow{}
		}
		row := c.state.nodeObserved[cid][node]
		row.switchTaskID = args[2].Value.(string)
		row.switchPhase = args[3].Value.(string)
		row.switchRaw = toBytes(args[4].Value)
		row.updatedAt = args[6].Value.(time.Time)
		c.state.nodeObserved[cid][node] = row
	case strings.Contains(q, "INSERT INTO maas_dp_node_observed") && strings.Contains(q, "device_stack_status"):
		cid := args[0].Value.(string)
		node := args[1].Value.(string)
		if c.state.nodeObserved[cid] == nil {
			c.state.nodeObserved[cid] = map[string]fakeNodeObservedRow{}
		}
		row := c.state.nodeObserved[cid][node]
		row.stackRaw = toBytes(args[2].Value)
		row.updatedAt = args[4].Value.(time.Time)
		c.state.nodeObserved[cid][node] = row
	}
	return driver.RowsAffected(1), nil
}

func (c *fakePGConn) QueryContext(_ context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	c.state.mu.Lock()
	defer c.state.mu.Unlock()

	q := strings.TrimSpace(query)
	switch {
	case strings.Contains(q, "SELECT revision FROM maas_dp_cluster_desired"):
		cid := args[0].Value.(string)
		row, ok := c.state.clusterDesired[cid]
		if !ok {
			return &fakeRows{cols: []string{"revision"}}, nil
		}
		return &fakeRows{cols: []string{"revision"}, data: [][]driver.Value{{row.rev}}}, nil

	case strings.Contains(q, "FROM maas_dp_cluster_desired"):
		cid := args[0].Value.(string)
		row, ok := c.state.clusterDesired[cid]
		if !ok {
			return &fakeRows{cols: []string{"revision", "passthrough_spec", "upgrade_spec", "device_stack_spec", "extensions", "updated_at"}}, nil
		}
		return &fakeRows{
			cols: []string{"revision", "passthrough_spec", "upgrade_spec", "device_stack_spec", "extensions", "updated_at"},
			data: [][]driver.Value{{row.rev, row.passRaw, row.upgRaw, row.stackRaw, row.extRaw, row.updatedAt}},
		}, nil

	case strings.Contains(q, "FROM maas_dp_node_switch_desired"):
		cid := args[0].Value.(string)
		var data [][]driver.Value
		for _, r := range c.state.nodeTasks[cid] {
			data = append(data, []driver.Value{r.nodeName, r.taskID, r.vendor, r.mode, r.strategy, r.cordon, r.vgpuRaw, r.modeRaw})
		}
		return &fakeRows{
			cols: []string{"node_name", "task_id", "vendor", "target_mode", "uninstall_strategy", "cordon_during_switch", "vgpu_config", "mode_config"},
			data: data,
		}, nil

	case strings.Contains(q, "FROM maas_dp_cluster_observed"):
		cid := args[0].Value.(string)
		row, ok := c.state.clusterObserved[cid]
		if !ok {
			return &fakeRows{cols: []string{"observed_revision", "bootstrap_status", "upgrade_status", "extensions", "updated_at"}}, nil
		}
		return &fakeRows{
			cols: []string{"observed_revision", "bootstrap_status", "upgrade_status", "extensions", "updated_at"},
			data: [][]driver.Value{{row.obsRev, row.bootRaw, row.upgRaw, row.extRaw, row.updatedAt}},
		}, nil

	case strings.Contains(q, "SELECT switch_status FROM maas_dp_node_observed") && strings.Contains(q, "AND node_name = $2"):
		cid := args[0].Value.(string)
		node := args[1].Value.(string)
		row, ok := c.state.nodeObserved[cid][node]
		if !ok {
			return &fakeRows{cols: []string{"switch_status"}}, nil
		}
		return &fakeRows{cols: []string{"switch_status"}, data: [][]driver.Value{{row.switchRaw}}}, nil

	case strings.Contains(q, "SELECT switch_status FROM maas_dp_node_observed"):
		cid := args[0].Value.(string)
		var data [][]driver.Value
		for _, r := range c.state.nodeObserved[cid] {
			if len(r.switchRaw) > 0 {
				data = append(data, []driver.Value{r.switchRaw})
			}
		}
		return &fakeRows{cols: []string{"switch_status"}, data: data}, nil

	case strings.Contains(q, "SELECT device_stack_status FROM maas_dp_node_observed") && strings.Contains(q, "AND node_name = $2"):
		cid := args[0].Value.(string)
		node := args[1].Value.(string)
		row, ok := c.state.nodeObserved[cid][node]
		if !ok {
			return &fakeRows{cols: []string{"device_stack_status"}}, nil
		}
		return &fakeRows{cols: []string{"device_stack_status"}, data: [][]driver.Value{{row.stackRaw}}}, nil

	case strings.Contains(q, "SELECT device_stack_status FROM maas_dp_node_observed"):
		cid := args[0].Value.(string)
		var data [][]driver.Value
		for _, r := range c.state.nodeObserved[cid] {
			if len(r.stackRaw) > 0 {
				data = append(data, []driver.Value{r.stackRaw})
			}
		}
		return &fakeRows{cols: []string{"device_stack_status"}, data: data}, nil
	}
	return &fakeRows{}, nil
}

type fakeRows struct {
	cols []string
	data [][]driver.Value
	idx  int
}

func (r *fakeRows) Columns() []string { return r.cols }
func (r *fakeRows) Close() error      { return nil }
func (r *fakeRows) Next(dest []driver.Value) error {
	if r.idx >= len(r.data) {
		return io.EOF
	}
	copy(dest, r.data[r.idx])
	r.idx++
	return nil
}

var (
	registerFakeOnce sync.Once
	sharedFakeState  *fakePGState
)

func openFakePGDB(t *testing.T) (*sql.DB, *fakePGState) {
	t.Helper()
	st := &fakePGState{
		clusterDesired:  map[string]fakeClusterDesiredRow{},
		nodeTasks:       map[string]map[string]fakeNodeTaskRow{},
		clusterObserved: map[string]fakeClusterObservedRow{},
		nodeObserved:    map[string]map[string]fakeNodeObservedRow{},
	}
	registerFakeOnce.Do(func() {
		sharedFakeState = st
		sql.Register("fakepg_sqlstore_test", &fakePGDriver{state: sharedFakeState})
	})
	// Reset shared state for each test invocation.
	sharedFakeState.mu.Lock()
	sharedFakeState.schemaExecuted = false
	sharedFakeState.clusterDesired = map[string]fakeClusterDesiredRow{}
	sharedFakeState.nodeTasks = map[string]map[string]fakeNodeTaskRow{}
	sharedFakeState.clusterObserved = map[string]fakeClusterObservedRow{}
	sharedFakeState.nodeObserved = map[string]map[string]fakeNodeObservedRow{}
	sharedFakeState.mu.Unlock()

	db, err := sql.Open("fakepg_sqlstore_test", "")
	if err != nil {
		t.Fatalf("sql.Open: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return db, sharedFakeState
}

func TestSQLStoreRoundTripAndGuards(t *testing.T) {
	ctx := context.Background()
	db, st := openFakePGDB(t)
	store, err := New(db)
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	if err := store.EnsureSchema(ctx); err != nil {
		t.Fatalf("EnsureSchema: %v", err)
	}
	if !st.schemaExecuted {
		t.Fatal("expected schema DDL to execute")
	}

	const clusterID = "pg-cluster-1"
	rev1, err := store.UpsertClusterConfig(ctx, clusterID, dpcontroller.ClusterConfigPatch{
		PassthroughBootstrap: &api.PassthroughBootstrapSpec{
			Enabled: true,
			Image:   "nvcr.io/nvidia/k8s-device-plugin:v0.17.0",
		},
	})
	if err != nil || rev1 == "" {
		t.Fatalf("UpsertClusterConfig: rev=%q err=%v", rev1, err)
	}

	// Pull with empty revision returns desired state; pulling again with rev1 short-circuits.
	pulled, changed, err := store.PullDesiredState(ctx, clusterID, "")
	if err != nil || !changed || pulled == nil || pulled.Revision != rev1 {
		t.Fatalf("expected changed pull with rev1=%q, got changed=%v pulled=%+v err=%v", rev1, changed, pulled, err)
	}
	_, changed, err = store.PullDesiredState(ctx, clusterID, rev1)
	if err != nil || changed {
		t.Fatalf("expected revision short-circuit (changed=false), got changed=%v err=%v", changed, err)
	}

	// Upsert node switch task bumps revision and shows up in next pull.
	rev2, err := store.UpsertNodeSwitchTask(ctx, clusterID, api.SwitchRequest{
		TaskID:            "task-sql-1",
		ClusterID:         clusterID,
		NodeName:          "gpu-1",
		TargetMode:        api.GPUModeVGPU,
		UninstallStrategy: api.UninstallStrategyNodeScoped,
		VGPUConfig:        &api.VGPUConfig{DeviceSplitCount: 8},
	})
	if err != nil || rev2 == rev1 {
		t.Fatalf("UpsertNodeSwitchTask: rev1=%q rev2=%q err=%v", rev1, rev2, err)
	}
	pulled2, changed, err := store.PullDesiredState(ctx, clusterID, rev1)
	if err != nil || !changed || len(pulled2.NodeGPUModeTasks) != 1 || pulled2.NodeGPUModeTasks[0].VGPUConfig.DeviceSplitCount != 8 {
		t.Fatalf("unexpected pull after task upsert: changed=%v pulled=%+v err=%v", changed, pulled2, err)
	}

	// Report observed switch status and verify terminal regression guard in SQL store.
	now := time.Now().UTC()
	if err := store.ReportNodeSwitchStatus(ctx, api.SwitchStatus{
		TaskID:     "task-sql-1",
		ClusterID:  clusterID,
		NodeName:   "gpu-1",
		TargetMode: api.GPUModeVGPU,
		Phase:      api.PhaseSucceeded,
		UpdatedAt:  now,
	}); err != nil {
		t.Fatalf("ReportNodeSwitchStatus: %v", err)
	}
	if err := store.ReportNodeSwitchStatus(ctx, api.SwitchStatus{
		TaskID:     "task-sql-1",
		ClusterID:  clusterID,
		NodeName:   "gpu-1",
		TargetMode: api.GPUModeVGPU,
		Phase:      api.PhaseVerifying,
		UpdatedAt:  now.Add(time.Second),
	}); err != nil {
		t.Fatalf("ReportNodeSwitchStatus regression attempt: %v", err)
	}
	gotSw, err := store.GetNodeSwitchStatus(ctx, clusterID, "gpu-1")
	if err != nil || gotSw == nil || gotSw.Phase != api.PhaseSucceeded {
		t.Fatalf("expected Succeeded preserved, got %+v err=%v", gotSw, err)
	}
	hydrated, err := store.LoadNodeSwitchStatuses(ctx, clusterID)
	if err != nil || len(hydrated) != 1 {
		t.Fatalf("LoadNodeSwitchStatuses: %+v err=%v", hydrated, err)
	}

	// Report observed bootstrap + device stack and read back.
	if err := store.ReportPassthroughBootstrap(ctx, api.PassthroughBootstrapStatus{
		ClusterID:  clusterID,
		InstanceID: "inst-1",
		Sequence:   1,
		Phase:      api.PassthroughPhaseReady,
		UpdatedAt:  now,
	}); err != nil {
		t.Fatalf("ReportPassthroughBootstrap: %v", err)
	}
	obs, err := store.GetClusterObserved(ctx, clusterID)
	if err != nil || obs == nil || obs.PassthroughBootstrap == nil || obs.PassthroughBootstrap.Phase != api.PassthroughPhaseReady {
		t.Fatalf("unexpected cluster observed: %+v err=%v", obs, err)
	}

	if err := store.ReportNodeDeviceStack(ctx, api.NodeDeviceStackStatus{
		ClusterID:       clusterID,
		NodeName:        "c86-1",
		Phase:           "Ready",
		ProfilesSummary: "c86-hygon",
		UpdatedAt:       now,
	}); err != nil {
		t.Fatalf("ReportNodeDeviceStack: %v", err)
	}
	stacks, err := store.ListNodeDeviceStacks(ctx, clusterID)
	if err != nil || len(stacks) != 1 || stacks[0].ProfilesSummary != "c86-hygon" {
		t.Fatalf("unexpected device stacks: %+v err=%v", stacks, err)
	}
}

func TestSchemaSQLMatchesDeployFile(t *testing.T) {
	deployPath := filepath.Join("..", "..", "..", "..", "deploy", "sql", "device_plugin_schema.sql")
	raw, err := os.ReadFile(deployPath)
	if err != nil {
		t.Fatalf("read %s: %v", deployPath, err)
	}
	normalize := func(s string) string {
		var lines []string
		for _, line := range strings.Split(s, "\n") {
			trimmed := strings.TrimSpace(line)
			if trimmed == "" || strings.HasPrefix(trimmed, "--") {
				continue
			}
			lines = append(lines, trimmed)
		}
		return strings.Join(lines, "\n")
	}
	if got, want := normalize(SchemaSQL), normalize(string(raw)); got != want {
		t.Fatalf("sqlstore.SchemaSQL drifted from deploy/sql/device_plugin_schema.sql:\ngot:\n%s\n\nwant:\n%s", got, want)
	}
}
