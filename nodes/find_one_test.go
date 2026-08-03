package nodes_test

import (
	"context"
	"strings"
	"testing"

	gen "christiangeorgelucas/mongo-connector/gen"
	"christiangeorgelucas/mongo-connector/nodes"
)

func TestFindOne_MissingDatabaseOrCollection(t *testing.T) {
	ax := newTestContext(t)
	input := &gen.FindOneRequest{Connection: &gen.Connection{Uri: "mongodb://localhost/"}}
	_, err := nodes.FindOne(context.Background(), ax, input)
	if err == nil || !strings.Contains(err.Error(), "database and collection are required") {
		t.Fatalf("expected a database/collection-required error, got %v", err)
	}
}

func TestFindOne_MalformedFilter(t *testing.T) {
	ax := newTestContext(t)
	input := &gen.FindOneRequest{Connection: &gen.Connection{Uri: "mongodb://localhost/"}, Database: "d", Collection: "c", Filter: `{bad`}
	_, err := nodes.FindOne(context.Background(), ax, input)
	if err == nil || !strings.Contains(err.Error(), "filter:") {
		t.Fatalf("expected a filter-parsing error, got %v", err)
	}
}

func TestFindOne_MalformedProjection(t *testing.T) {
	ax := newTestContext(t)
	input := &gen.FindOneRequest{Connection: &gen.Connection{Uri: "mongodb://localhost/"}, Database: "d", Collection: "c", Projection: `[not an object]`}
	_, err := nodes.FindOne(context.Background(), ax, input)
	if err == nil || !strings.Contains(err.Error(), "projection:") {
		t.Fatalf("expected a projection-parsing error, got %v", err)
	}
}
