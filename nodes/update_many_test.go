package nodes_test

import (
	"context"
	"strings"
	"testing"

	gen "christiangeorgelucas/mongo-connector/gen"
	"christiangeorgelucas/mongo-connector/nodes"
)

func TestUpdateMany_MissingUpdate(t *testing.T) {
	ax := newTestContext(t)
	input := &gen.UpdateManyRequest{Connection: &gen.Connection{Uri: "mongodb://localhost/"}, Database: "d", Collection: "c"}
	_, err := nodes.UpdateMany(context.Background(), ax, input)
	if err == nil || !strings.Contains(err.Error(), "update is required") {
		t.Fatalf("expected an update-required error, got %v", err)
	}
}

func TestUpdateMany_MissingDatabaseOrCollection(t *testing.T) {
	ax := newTestContext(t)
	input := &gen.UpdateManyRequest{Connection: &gen.Connection{Uri: "mongodb://localhost/"}, Update: `{"$set":{"a":1}}`}
	_, err := nodes.UpdateMany(context.Background(), ax, input)
	if err == nil || !strings.Contains(err.Error(), "database and collection are required") {
		t.Fatalf("expected a database/collection-required error, got %v", err)
	}
}
