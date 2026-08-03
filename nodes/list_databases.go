package nodes

import (
	"context"
	"fmt"

	"christiangeorgelucas/mongo-connector/axiom"
	gen "christiangeorgelucas/mongo-connector/gen"
)

// ListDatabases lists databases visible to the connection, for agent
// introspection.
func ListDatabases(ctx context.Context, ax axiom.Context, input *gen.ListDatabasesRequest) (*gen.ListDatabasesResponse, error) {
	client, err := openClient(ctx, ax, input.GetConnection())
	if err != nil {
		return nil, err
	}
	defer client.Disconnect(context.Background())

	opCtx, cancel := context.WithTimeout(ctx, opTimeout)
	defer cancel()

	result, err := client.ListDatabases(opCtx, map[string]any{})
	if err != nil {
		return nil, fmt.Errorf("listing databases: %w", mapOpError(err))
	}

	dbs := make([]*gen.DatabaseInfo, 0, len(result.Databases))
	for _, d := range result.Databases {
		dbs = append(dbs, &gen.DatabaseInfo{
			Name:       d.Name,
			SizeOnDisk: d.SizeOnDisk,
			Empty:      d.Empty,
		})
	}

	return &gen.ListDatabasesResponse{Databases: dbs}, nil
}
