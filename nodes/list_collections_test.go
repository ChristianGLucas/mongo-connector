package nodes_test

import (
	"context"
	"strings"
	"testing"

	gen "christiangeorgelucas/mongo-connector/gen"
	"christiangeorgelucas/mongo-connector/nodes"
)

func TestListCollections_MissingDatabase(t *testing.T) {
	ax := newTestContext(t)
	input := &gen.ListCollectionsRequest{Connection: &gen.Connection{Uri: "mongodb://localhost/"}}
	_, err := nodes.ListCollections(context.Background(), ax, input)
	if err == nil || !strings.Contains(err.Error(), "database is required") {
		t.Fatalf("expected a database-required error, got %v", err)
	}
}
