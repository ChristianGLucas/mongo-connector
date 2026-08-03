package nodes

import (
	"context"
	"fmt"
	"strings"

	"christiangeorgelucas/mongo-connector/axiom"
	gen "christiangeorgelucas/mongo-connector/gen"
)

// DeleteOne deletes at most one document matching a filter. Deleting when
// nothing matches is a successful no-op (deleted_count: 0), not an error —
// naturally idempotent under at-least-once retry.
func DeleteOne(ctx context.Context, ax axiom.Context, input *gen.DeleteOneRequest) (*gen.DeleteOneResponse, error) {
	database := strings.TrimSpace(input.GetDatabase())
	collection := strings.TrimSpace(input.GetCollection())
	if database == "" || collection == "" {
		return nil, fmt.Errorf("database and collection are required")
	}

	filter, err := decodeDocument(input.GetFilter())
	if err != nil {
		return nil, fmt.Errorf("filter: %w", err)
	}

	client, err := openClient(ctx, ax, input.GetConnection())
	if err != nil {
		return nil, err
	}
	defer client.Disconnect(context.Background())

	opCtx, cancel := context.WithTimeout(ctx, opTimeout)
	defer cancel()

	result, err := client.Database(database).Collection(collection).DeleteOne(opCtx, filter)
	if err != nil {
		return nil, fmt.Errorf("deleting document: %w", mapOpError(err))
	}

	return &gen.DeleteOneResponse{DeletedCount: result.DeletedCount}, nil
}
