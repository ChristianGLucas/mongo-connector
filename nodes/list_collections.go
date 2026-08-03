package nodes

import (
	"context"
	"fmt"
	"strings"

	"christiangeorgelucas/mongo-connector/axiom"
	gen "christiangeorgelucas/mongo-connector/gen"
)

// ListCollections lists collections (and views) within one database, for
// agent introspection before writing a query against it.
func ListCollections(ctx context.Context, ax axiom.Context, input *gen.ListCollectionsRequest) (*gen.ListCollectionsResponse, error) {
	database := strings.TrimSpace(input.GetDatabase())
	if database == "" {
		return nil, fmt.Errorf("database is required")
	}

	client, err := openClient(ctx, ax, input.GetConnection())
	if err != nil {
		return nil, err
	}
	defer client.Disconnect(context.Background())

	opCtx, cancel := context.WithTimeout(ctx, opTimeout)
	defer cancel()

	specs, err := client.Database(database).ListCollectionSpecifications(opCtx, map[string]any{})
	if err != nil {
		return nil, fmt.Errorf("listing collections: %w", mapOpError(err))
	}

	collections := make([]*gen.CollectionInfo, 0, len(specs))
	for _, s := range specs {
		collections = append(collections, &gen.CollectionInfo{
			Name: s.Name,
			Type: s.Type,
		})
	}

	return &gen.ListCollectionsResponse{Collections: collections}, nil
}
