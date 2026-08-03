package nodes

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"christiangeorgelucas/mongo-connector/axiom"
	gen "christiangeorgelucas/mongo-connector/gen"
)

// FindOne finds at most one document matching a filter. A well-formed
// request that simply matches nothing is NOT an error — see
// FindOneResponse.found.
func FindOne(ctx context.Context, ax axiom.Context, input *gen.FindOneRequest) (*gen.FindOneResponse, error) {
	database := strings.TrimSpace(input.GetDatabase())
	collection := strings.TrimSpace(input.GetCollection())
	if database == "" || collection == "" {
		return nil, fmt.Errorf("database and collection are required")
	}

	filter, err := decodeDocument(input.GetFilter())
	if err != nil {
		return nil, fmt.Errorf("filter: %w", err)
	}
	projection, err := decodeDocument(input.GetProjection())
	if err != nil {
		return nil, fmt.Errorf("projection: %w", err)
	}

	client, err := openClient(ctx, ax, input.GetConnection())
	if err != nil {
		return nil, err
	}
	defer client.Disconnect(context.Background())

	opCtx, cancel := context.WithTimeout(ctx, opTimeout)
	defer cancel()

	var opts *options.FindOneOptionsBuilder
	if len(projection) > 0 {
		opts = options.FindOne().SetProjection(projection)
	}

	raw, err := client.Database(database).Collection(collection).FindOne(opCtx, filter, opts).Raw()
	if err != nil {
		if errors.Is(err, mongo.ErrNoDocuments) {
			return &gen.FindOneResponse{Found: false}, nil
		}
		return nil, fmt.Errorf("finding document: %w", mapOpError(err))
	}

	doc, err := rawToEJSON(raw)
	if err != nil {
		return nil, err
	}

	return &gen.FindOneResponse{Document: doc, Found: true}, nil
}
