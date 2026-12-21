//go:build integration

package events

import (
	"context"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/redpanda"
)

// Runs the Makefile's schemas-register and schemas-check (the check CI runs
// against the base branch's schema) on a fresh Redpanda: the current schema must
// pass and testdata/trip_event.breaking.avsc must be rejected.
func TestIntegrationCompatibilityCheckRejectsBreakingSchema(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	rp, err := redpanda.Run(ctx, "redpandadata/redpanda:v26.3.2")
	testcontainers.CleanupContainer(t, rp)
	if err != nil {
		t.Fatal(err)
	}
	for host, in := range map[string]string{
		"../../../schemas/trip_event.avsc":  "/schemas/trip_event.avsc",
		"testdata/trip_event.breaking.avsc": "/schemas/breaking.avsc",
	} {
		if err := rp.CopyFileToContainer(ctx, host, in, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	rpk := "RPK=docker exec -i " + rp.GetContainerID() + " rpk"
	make := func(args ...string) (string, error) {
		out, err := exec.CommandContext(ctx, "make", append([]string{"-s", "-C", "../../..", rpk}, args...)...).CombinedOutput()
		return string(out), err
	}

	if out, err := make("schemas-register"); err != nil {
		t.Fatalf("schemas-register: %v\n%s", err, out)
	}
	if out, err := make("schemas-check"); err != nil {
		t.Fatalf("the registered schema must check as compatible: %v\n%s", err, out)
	}
	out, err := make("schemas-check", "SCHEMA=/schemas/breaking.avsc")
	if err == nil {
		t.Fatalf("schemas-check accepted a breaking schema:\n%s", out)
	}
	if !strings.Contains(out, "Schema is not compatible") {
		t.Fatalf("expected the registry's incompatibility verdict, got:\n%s", out)
	}
}
