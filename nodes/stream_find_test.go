package nodes_test

import (
	"context"
	"strings"
	"testing"

	gen "christiangeorgelucas/mongo-connector/gen"
	"christiangeorgelucas/mongo-connector/nodes"
)

func TestStreamFind_MissingDatabaseOrCollection(t *testing.T) {
	ax := newTestContext(t)
	in := make(chan *gen.StreamFindRequest, 1)
	in <- &gen.StreamFindRequest{Connection: &gen.Connection{Uri: "mongodb://localhost/"}}
	close(in)

	err := nodes.StreamFind(context.Background(), ax, in, func(f *gen.StreamFindFrame) error { return nil })
	if err == nil || !strings.Contains(err.Error(), "database and collection are required") {
		t.Fatalf("expected a database/collection-required error, got %v", err)
	}
}

func TestStreamFind_MalformedFilter(t *testing.T) {
	ax := newTestContext(t)
	in := make(chan *gen.StreamFindRequest, 1)
	in <- &gen.StreamFindRequest{Connection: &gen.Connection{Uri: "mongodb://localhost/"}, Database: "d", Collection: "c", Filter: `{bad`}
	close(in)

	err := nodes.StreamFind(context.Background(), ax, in, func(f *gen.StreamFindFrame) error { return nil })
	if err == nil || !strings.Contains(err.Error(), "filter:") {
		t.Fatalf("expected a filter-parsing error, got %v", err)
	}
}
