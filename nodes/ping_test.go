package nodes_test

import (
	"context"
	"strings"
	"testing"
	"time"

	gen "christiangeorgelucas/mongo-connector/gen"
	"christiangeorgelucas/mongo-connector/nodes"
)

func TestPing_UnreachableHost_BoundedTimeout(t *testing.T) {
	ax := newTestContext(t)
	// 203.0.113.0/24 is TEST-NET-3 (RFC 5737) — guaranteed non-routable, so
	// this proves an unreachable host fails with a clean typed error inside
	// connectTimeout rather than hanging on an OS-level TCP timeout.
	input := &gen.PingRequest{Connection: &gen.Connection{Uri: "mongodb://203.0.113.1:27017/"}}

	start := time.Now()
	_, err := nodes.Ping(context.Background(), ax, input)
	elapsed := time.Since(start)

	if err == nil {
		t.Fatal("expected an error for an unreachable host, got nil")
	}
	if elapsed > 20*time.Second {
		t.Errorf("Ping took %v to fail — connectTimeout should bound this well under 20s", elapsed)
	}
}

func TestPing_MissingConnectionURI(t *testing.T) {
	ax := newTestContext(t)
	input := &gen.PingRequest{Connection: &gen.Connection{}}
	_, err := nodes.Ping(context.Background(), ax, input)
	if err == nil || !strings.Contains(err.Error(), "uri_secret_name or connection.uri is required") {
		t.Fatalf("expected a uri-required error, got %v", err)
	}
}
