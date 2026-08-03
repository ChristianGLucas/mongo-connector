package nodes_test

import (
	"context"
	"strings"
	"testing"

	gen "christiangeorgelucas/mongo-connector/gen"
	"christiangeorgelucas/mongo-connector/nodes"
)

func TestUpdateOne_MissingUpdate(t *testing.T) {
	ax := newTestContext(t)
	input := &gen.UpdateOneRequest{Connection: &gen.Connection{Uri: "mongodb://localhost/"}, Database: "d", Collection: "c", Filter: `{"_id":1}`}
	_, err := nodes.UpdateOne(context.Background(), ax, input)
	if err == nil || !strings.Contains(err.Error(), "update is required") {
		t.Fatalf("expected an update-required error, got %v", err)
	}
}

func TestUpdateOne_MalformedFilter(t *testing.T) {
	ax := newTestContext(t)
	input := &gen.UpdateOneRequest{Connection: &gen.Connection{Uri: "mongodb://localhost/"}, Database: "d", Collection: "c", Filter: `{bad`, Update: `{"$set":{"a":1}}`}
	_, err := nodes.UpdateOne(context.Background(), ax, input)
	if err == nil || !strings.Contains(err.Error(), "filter:") {
		t.Fatalf("expected a filter-parsing error, got %v", err)
	}
}
