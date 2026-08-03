package nodes_test

import (
	"context"
	"strings"
	"testing"

	gen "christiangeorgelucas/mongo-connector/gen"
	"christiangeorgelucas/mongo-connector/nodes"
)

func TestListDatabases_MissingConnectionURI(t *testing.T) {
	ax := newTestContext(t)
	input := &gen.ListDatabasesRequest{Connection: &gen.Connection{}}
	_, err := nodes.ListDatabases(context.Background(), ax, input)
	if err == nil || !strings.Contains(err.Error(), "uri_secret_name or connection.uri is required") {
		t.Fatalf("expected a uri-required error, got %v", err)
	}
}
