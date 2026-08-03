package nodes_test

import (
	"context"
	"strings"
	"testing"

	gen "christiangeorgelucas/mongo-connector/gen"
	"christiangeorgelucas/mongo-connector/nodes"
)

func TestInsertMany_EmptyDocuments(t *testing.T) {
	ax := newTestContext(t)
	input := &gen.InsertManyRequest{Connection: &gen.Connection{Uri: "mongodb://localhost/"}, Database: "d", Collection: "c"}
	_, err := nodes.InsertMany(context.Background(), ax, input)
	if err == nil || !strings.Contains(err.Error(), "documents is required") {
		t.Fatalf("expected a documents-required error, got %v", err)
	}
}

func TestInsertMany_MalformedDocumentIsIndexed(t *testing.T) {
	ax := newTestContext(t)
	input := &gen.InsertManyRequest{
		Connection: &gen.Connection{Uri: "mongodb://localhost/"}, Database: "d", Collection: "c",
		Documents: []string{`{"ok":1}`, `{not valid json`},
	}
	_, err := nodes.InsertMany(context.Background(), ax, input)
	if err == nil || !strings.Contains(err.Error(), "documents[1]") {
		t.Fatalf("expected an error naming the failing index documents[1], got %v", err)
	}
}
