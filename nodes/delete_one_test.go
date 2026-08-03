package nodes_test

import (
	"context"
	"strings"
	"testing"

	gen "christiangeorgelucas/mongo-connector/gen"
	"christiangeorgelucas/mongo-connector/nodes"
)

func TestDeleteOne_MissingDatabaseOrCollection(t *testing.T) {
	ax := newTestContext(t)
	input := &gen.DeleteOneRequest{Connection: &gen.Connection{Uri: "mongodb://localhost/"}, Filter: `{"_id":1}`}
	_, err := nodes.DeleteOne(context.Background(), ax, input)
	if err == nil || !strings.Contains(err.Error(), "database and collection are required") {
		t.Fatalf("expected a database/collection-required error, got %v", err)
	}
}

func TestDeleteOne_MalformedFilter(t *testing.T) {
	ax := newTestContext(t)
	input := &gen.DeleteOneRequest{Connection: &gen.Connection{Uri: "mongodb://localhost/"}, Database: "d", Collection: "c", Filter: `{bad`}
	_, err := nodes.DeleteOne(context.Background(), ax, input)
	if err == nil || !strings.Contains(err.Error(), "filter:") {
		t.Fatalf("expected a filter-parsing error, got %v", err)
	}
}
