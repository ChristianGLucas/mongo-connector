package nodes_test

import (
	"context"
	"strings"
	"testing"

	gen "christiangeorgelucas/mongo-connector/gen"
	"christiangeorgelucas/mongo-connector/nodes"
)

func TestDeleteMany_MissingDatabaseOrCollection(t *testing.T) {
	ax := newTestContext(t)
	input := &gen.DeleteManyRequest{Connection: &gen.Connection{Uri: "mongodb://localhost/"}}
	_, err := nodes.DeleteMany(context.Background(), ax, input)
	if err == nil || !strings.Contains(err.Error(), "database and collection are required") {
		t.Fatalf("expected a database/collection-required error, got %v", err)
	}
}
