package nodes_test

import (
	"context"
	"strings"
	"testing"

	gen "christiangeorgelucas/mongo-connector/gen"
	"christiangeorgelucas/mongo-connector/nodes"
)

func TestFind_MissingDatabaseOrCollection(t *testing.T) {
	ax := newTestContext(t)
	input := &gen.FindRequest{Connection: &gen.Connection{Uri: "mongodb://localhost/"}}
	_, err := nodes.Find(context.Background(), ax, input)
	if err == nil || !strings.Contains(err.Error(), "database and collection are required") {
		t.Fatalf("expected a database/collection-required error, got %v", err)
	}
}

func TestFind_MalformedSort(t *testing.T) {
	ax := newTestContext(t)
	input := &gen.FindRequest{Connection: &gen.Connection{Uri: "mongodb://localhost/"}, Database: "d", Collection: "c", Sort: `{unterminated`}
	_, err := nodes.Find(context.Background(), ax, input)
	if err == nil || !strings.Contains(err.Error(), "sort:") {
		t.Fatalf("expected a sort-parsing error, got %v", err)
	}
}
