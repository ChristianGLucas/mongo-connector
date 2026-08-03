package nodes

import (
	"context"
	"fmt"
	"strings"

	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"christiangeorgelucas/mongo-connector/axiom"
	gen "christiangeorgelucas/mongo-connector/gen"
)

// UpdateMany updates every document matching a filter. Same operator
// syntax and idempotency hazards as UpdateOne, applied to every matched
// document; see UpdateManyRequest's doc comment for MongoDB's single-
// document upsert semantics even under "many."
func UpdateMany(ctx context.Context, ax axiom.Context, input *gen.UpdateManyRequest) (*gen.UpdateManyResponse, error) {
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

	opts := options.UpdateMany().SetUpsert(input.GetUpsert())
	result, err := client.Database(database).Collection(collection).UpdateMany(opCtx, filter, update, opts)
	if err != nil {
		return nil, fmt.Errorf("updating documents: %w", mapOpError(err))
	}

	resp := &gen.UpdateManyResponse{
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
