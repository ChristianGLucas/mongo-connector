package nodes

import (
	"context"
	"fmt"
	"strings"

	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"christiangeorgelucas/mongo-connector/axiom"
	gen "christiangeorgelucas/mongo-connector/gen"
)

// UpdateOne updates at most one document matching a filter. See
// UpdateOneRequest's doc comment for the at-least-once idempotency hazard
// of non-$set operators.
func UpdateOne(ctx context.Context, ax axiom.Context, input *gen.UpdateOneRequest) (*gen.UpdateOneResponse, error) {
	database := strings.TrimSpace(input.GetDatabase())
	collection := strings.TrimSpace(input.GetCollection())
	if database == "" || collection == "" {
		return nil, fmt.Errorf("database and collection are required")
	}

	filter, err := decodeDocument(input.GetFilter())
	if err != nil {
		return nil, fmt.Errorf("filter: %w", err)
	}
	update, err := decodeDocument(input.GetUpdate())
	if err != nil {
		return nil, fmt.Errorf("update: %w", err)
	}
	if len(update) == 0 {
		return nil, fmt.Errorf("update is required")
	}

	client, err := openClient(ctx, ax, input.GetConnection())
	if err != nil {
		return nil, err
	}
	defer client.Disconnect(context.Background())

	opCtx, cancel := context.WithTimeout(ctx, opTimeout)
	defer cancel()

	opts := options.UpdateOne().SetUpsert(input.GetUpsert())
	result, err := client.Database(database).Collection(collection).UpdateOne(opCtx, filter, update, opts)
	if err != nil {
		return nil, fmt.Errorf("updating document: %w", mapOpError(err))
	}

	resp := &gen.UpdateOneResponse{
		MatchedCount:  result.MatchedCount,
		ModifiedCount: result.ModifiedCount,
	}
	if result.UpsertedID != nil {
		id, err := valueToEJSON(result.UpsertedID)
		if err != nil {
			return nil, err
		}
		resp.UpsertedId = id
		resp.Upserted = true
	}
	return resp, nil
}
