package nodes_test

import (
	"context"
	"strings"
	"testing"

	gen "christiangeorgelucas/mongo-connector/gen"
	"christiangeorgelucas/mongo-connector/nodes"
)

func TestCountDocuments_MissingDatabaseOrCollection(t *testing.T) {
	ax := newTestContext(t)
	input := &gen.CountDocumentsRequest{Connection: &gen.Connection{Uri: "mongodb://localhost/"}}
	_, err := nodes.CountDocuments(context.Background(), ax, input)
	if err == nil || !strings.Contains(err.Error(), "database and collection are required") {
		t.Fatalf("expected a database/collection-required error, got %v", err)
	}
}

func TestCountDocuments_MalformedFilter(t *testing.T) {
	ax := newTestContext(t)
	input := &gen.CountDocumentsRequest{Connection: &gen.Connection{Uri: "mongodb://localhost/"}, Database: "d", Collection: "c", Filter: `{bad`}
	_, err := nodes.CountDocuments(context.Background(), ax, input)
	if err == nil || !strings.Contains(err.Error(), "filter:") {
		t.Fatalf("expected a filter-parsing error, got %v", err)
	}
}
