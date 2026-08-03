package nodes

import (
	"context"
	"fmt"
	"strings"

	"christiangeorgelucas/mongo-connector/axiom"
	gen "christiangeorgelucas/mongo-connector/gen"
)

// CountDocuments counts documents matching a filter, without returning
// them.
func CountDocuments(ctx context.Context, ax axiom.Context, input *gen.CountDocumentsRequest) (*gen.CountDocumentsResponse, error) {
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

	count, err := client.Database(database).Collection(collection).CountDocuments(opCtx, filter)
	if err != nil {
		return nil, fmt.Errorf("counting documents: %w", mapOpError(err))
	}

	return &gen.CountDocumentsResponse{Count: count}, nil
}
