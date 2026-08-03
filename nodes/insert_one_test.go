package nodes_test

import (
	"context"
	"strings"
	"testing"

	gen "christiangeorgelucas/mongo-connector/gen"
	"christiangeorgelucas/mongo-connector/nodes"
)

func TestInsertOne_MissingDatabaseOrCollection(t *testing.T) {
	ax := newTestContext(t)
	input := &gen.InsertOneRequest{Connection: &gen.Connection{Uri: "mongodb://localhost/"}, Document: `{"a":1}`}
	_, err := nodes.InsertOne(context.Background(), ax, input)
	if err == nil || !strings.Contains(err.Error(), "database and collection are required") {
		t.Fatalf("expected a database/collection-required error, got %v", err)
	}
}

func TestInsertOne_MalformedDocument(t *testing.T) {
	ax := newTestContext(t)
	input := &gen.InsertOneRequest{Connection: &gen.Connection{Uri: "mongodb://localhost/"}, Database: "d", Collection: "c", Document: `{not valid json`}
	_, err := nodes.InsertOne(context.Background(), ax, input)
	if err == nil {
		t.Fatal("expected an error for malformed document JSON, got nil")
	}
}

func TestInsertOne_EmptyDocument(t *testing.T) {
	ax := newTestContext(t)
	input := &gen.InsertOneRequest{Connection: &gen.Connection{Uri: "mongodb://localhost/"}, Database: "d", Collection: "c", Document: `{}`}
	_, err := nodes.InsertOne(context.Background(), ax, input)
	if err == nil || !strings.Contains(err.Error(), "document is required") {
		t.Fatalf("expected a document-required error, got %v", err)
	}
}
