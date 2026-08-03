package nodes_test

import (
	"context"
	"strings"
	"testing"

	gen "christiangeorgelucas/mongo-connector/gen"
	"christiangeorgelucas/mongo-connector/nodes"
)

func TestAggregate_MissingPipeline(t *testing.T) {
	ax := newTestContext(t)
	input := &gen.AggregateRequest{Connection: &gen.Connection{Uri: "mongodb://localhost/"}, Database: "d", Collection: "c"}
	_, err := nodes.Aggregate(context.Background(), ax, input)
	if err == nil || !strings.Contains(err.Error(), "pipeline is required") {
		t.Fatalf("expected a pipeline-required error, got %v", err)
	}
}

func TestAggregate_NonArrayPipeline(t *testing.T) {
	ax := newTestContext(t)
	input := &gen.AggregateRequest{Connection: &gen.Connection{Uri: "mongodb://localhost/"}, Database: "d", Collection: "c", Pipeline: `{"$match": {}}`}
	_, err := nodes.Aggregate(context.Background(), ax, input)
	if err == nil {
		t.Fatal("expected an error for a non-array pipeline, got nil")
	}
}

func TestAggregate_MissingDatabaseOrCollection(t *testing.T) {
	ax := newTestContext(t)
	input := &gen.AggregateRequest{Connection: &gen.Connection{Uri: "mongodb://localhost/"}, Pipeline: `[{"$match":{}}]`}
	_, err := nodes.Aggregate(context.Background(), ax, input)
	if err == nil || !strings.Contains(err.Error(), "database and collection are required") {
		t.Fatalf("expected a database/collection-required error, got %v", err)
	}
}
