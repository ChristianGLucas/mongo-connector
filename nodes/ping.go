package nodes

import (
	"context"
	"fmt"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"

	"christiangeorgelucas/mongo-connector/axiom"
	gen "christiangeorgelucas/mongo-connector/gen"
)

// Ping checks connectivity to a MongoDB-wire-protocol deployment and reads
// back its server/wire version via the `buildInfo` command. An unreachable
// host, auth failure, or timeout comes back as a structured node error —
// never a response with zero-valued fields.
func Ping(ctx context.Context, ax axiom.Context, input *gen.PingRequest) (*gen.PingResponse, error) {
	start := time.Now()

	client, err := openClient(ctx, ax, input.GetConnection())
	if err != nil {
		return nil, err
	}
	defer client.Disconnect(context.Background())

	// Bounded by connectTimeout, not opTimeout: openClient already spent up
	// to connectTimeout confirming reachability, so buildInfo — a trivial
	// admin command on that now-known-good connection — gets its own
	// short, SEPARATE budget rather than a second full-length operation
	// timeout stacked on top. (An earlier version gave this call the full
	// opTimeout AND added a redundant fallback client.Ping() on failure,
	// which could push total worst-case latency past the platform's own
	// invocation ceiling for a genuinely unreachable host — deployed
	// testing caught the platform's own generic "context deadline
	// exceeded" 502 firing before this node's own typed error could
	// return. buildInfo needs no fallback re-check: openClient already IS
	// the reachability check.)
	opCtx, cancel := context.WithTimeout(ctx, connectTimeout)
	defer cancel()

	// buildInfo is the standard cross-implementation way to read back a
	// server's version/identity; run directly on the admin database rather
	// than through a typed helper since Client has no dedicated method.
	var result bson.M
	if err := client.Database("admin").RunCommand(opCtx, bson.D{{Key: "buildInfo", Value: 1}}).Decode(&result); err != nil {
		return nil, fmt.Errorf("running buildInfo: %w", mapOpError(err))
	}

	version, _ := result["version"].(string)
	implementation := detectImplementation(result)

	return &gen.PingResponse{
		ServerVersion:  version,
		Implementation: implementation,
		LatencyMs:      time.Since(start).Milliseconds(),
	}, nil
}

// detectImplementation makes a best-effort guess at which server
// implementation answered `buildInfo`, based on fields real MongoDB always
// includes and FerretDB (a common wire-protocol-compatible alternative)
// does not, or vice versa. This is NICE-TO-HAVE ONLY — never load-bearing:
// an empty return means "undeterminable," not an error.
func detectImplementation(buildInfo bson.M) string {
	// FerretDB's own buildInfo carries a nested "ferretdb" document (e.g.
	// {"version": "v2.7.0", "package": "docker-eval"}) alongside the
	// MongoDB-compatible top-level fields it reports for driver
	// compatibility — this nested key is the genuine distinguishing
	// signal, verified empirically against a real FerretDB v2.7.0
	// buildInfo response (a flat "ferretdb_version" key, guessed before
	// verifying, does not exist).
	if _, ok := buildInfo["ferretdb"]; ok {
		return "FerretDB"
	}
	if v, ok := buildInfo["gitVersion"]; ok {
		if _, isString := v.(string); isString {
			return "MongoDB"
		}
	}
	return ""
}
