package discovery

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"reflect"
	"testing"
	"time"

	"github.com/sonroyaalmerol/vector-k8s-helper/internal/config"
	"k8s.io/client-go/kubernetes/fake"
)

// TestEmitUnblocksOnContextCancel guards the SIGKILL-on-shutdown regression.
func TestEmitUnblocksOnContextCancel(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	w := NewWatcher(fake.NewSimpleClientset(), config.Config{}, logger)

	ctx, cancel := context.WithCancel(context.Background())
	w.ctx = ctx

	w.targets["a"] = Target{}

	w.emit()

	done := make(chan struct{})
	go func() {
		defer close(done)
		w.emit()
	}()

	cancel()

	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("emit did not return after context cancellation")
	}
}

// TestTargetEqualCoversEveryField fails when a new field bypasses targetEqual.
func TestTargetEqualCoversEveryField(t *testing.T) {
	const covered = 53
	if got := reflect.TypeFor[Target]().NumField(); got != covered {
		t.Fatalf("Target has %d fields, targetEqual covers %d: update both", got, covered)
	}

	a := Target{Name: "x", Labels: map[string]string{"a": "1"}}
	b := Target{Name: "x", Labels: map[string]string{"a": "1"}}
	if !targetEqual(&a, &b) {
		t.Fatal("identical targets reported unequal")
	}

	b.Labels["a"] = "2"
	if targetEqual(&a, &b) {
		t.Fatal("label change not detected")
	}

	c := Target{Name: "x", PortNumber: "9090"}
	d := Target{Name: "x", PortNumber: "9091"}
	if targetEqual(&c, &d) {
		t.Fatal("port change not detected")
	}
}

func TestRunReturnsOnContextCancel(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	cfg := config.Config{}
	cfg.Roles.Pod = true
	w := NewWatcher(fake.NewSimpleClientset(), cfg, logger)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- w.Run(ctx) }()

	time.Sleep(200 * time.Millisecond)
	cancel()

	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("Run returned %v, want context.Canceled", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("Run did not return after context cancellation")
	}
}
