package docstore

import (
	"context"
	"encoding/json"
	"sync"
	"testing"
	"time"

	"github.com/sangfor/maas/pkg/api"
	"github.com/sangfor/maas/pkg/deviceplugin"
	dpcontroller "github.com/sangfor/maas/pkg/deviceplugin/controller"
)

type memDocBackend struct {
	mu      sync.RWMutex
	desired map[string]struct {
		rev string
		raw []byte
	}
	observed map[string][]byte
}

func newMemDocBackend() *memDocBackend {
	return &memDocBackend{
		desired: map[string]struct {
			rev string
			raw []byte
		}{},
		observed: map[string][]byte{},
	}
}

func (b *memDocBackend) GetDesiredDocument(_ context.Context, clusterID string) ([]byte, string, bool, error) {
	b.mu.RLock()
	defer b.mu.RUnlock()
	d, ok := b.desired[clusterID]
	return d.raw, d.rev, ok, nil
}

func (b *memDocBackend) UpsertDesiredDocument(_ context.Context, clusterID, revision string, payload []byte) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.desired[clusterID] = struct {
		rev string
		raw []byte
	}{rev: revision, raw: append([]byte(nil), payload...)}
	return nil
}

func (b *memDocBackend) GetObservedDocument(_ context.Context, clusterID string) ([]byte, bool, error) {
	b.mu.RLock()
	defer b.mu.RUnlock()
	raw, ok := b.observed[clusterID]
	return raw, ok, nil
}

func (b *memDocBackend) UpsertObservedDocument(_ context.Context, clusterID string, payload []byte) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.observed[clusterID] = append([]byte(nil), payload...)
	return nil
}

func TestDocStoreFourMethodHostIntegration(t *testing.T) {
	ctx := context.Background()
	store, err := New(newMemDocBackend())
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	ctrl, err := dpcontroller.NewModule(dpcontroller.Options{
		DesiredStore:  store,
		ObservedStore: store,
		Logger:        deviceplugin.NopLogger{},
	})
	if err != nil {
		t.Fatalf("NewModule: %v", err)
	}

	const clusterID = "doc-cluster-1"
	rev, err := ctrl.SetPluginConfig(ctx, clusterID, "ascend-vnpu", map[string]string{"mode": "vir04"})
	if err != nil || rev == "" {
		t.Fatalf("SetPluginConfig: rev=%q err=%v", rev, err)
	}
	pulled, changed, err := store.PullDesiredState(ctx, clusterID, "")
	if err != nil || !changed || len(pulled.Extensions["ascend-vnpu"]) == 0 {
		t.Fatalf("PullDesiredState: changed=%v pulled=%+v err=%v", changed, pulled, err)
	}
	if _, changed, err := store.PullDesiredState(ctx, clusterID, rev); err != nil || changed {
		t.Fatalf("expected revision short-circuit, got changed=%v err=%v", changed, err)
	}

	if err := store.ReportPluginStatus(ctx, api.PluginStatusRecord{
		ClusterID:  clusterID,
		PluginName: "ascend-vnpu",
		EntityKey:  "node-1",
		Payload:    json.RawMessage(`{"phase":"Ready"}`),
		UpdatedAt:  time.Now().UTC(),
	}); err != nil {
		t.Fatalf("ReportPluginStatus: %v", err)
	}
	raw, err := ctrl.GetPluginStatus(ctx, clusterID, "ascend-vnpu", "node-1")
	if err != nil || string(raw) != `{"phase":"Ready"}` {
		t.Fatalf("unexpected GetPluginStatus: %q err=%v", string(raw), err)
	}
}
