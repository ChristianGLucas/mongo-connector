package nodes

import (
	"context"
	"fmt"
	"strings"

	"christiangeorgelucas/mongo-connector/axiom"
	gen "christiangeorgelucas/mongo-connector/gen"
)

// DeleteMany deletes every document matching a filter. Same idempotency
// note as DeleteOne — re-running against an already-emptied filter reports
// 0, never an error.
func DeleteMany(ctx context.Context, ax axiom.Context, input *gen.DeleteManyRequest) (*gen.DeleteManyResponse, error) {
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

	result, err := client.Database(database).Collection(collection).DeleteMany(opCtx, filter)
	if err != nil {
		return nil, fmt.Errorf("deleting documents: %w", mapOpError(err))
	}

	return &gen.DeleteManyResponse{DeletedCount: result.DeletedCount}, nil
}
