# mongo-connector

Generic document-database connector over the **MongoDB wire protocol** — the document-store
STATE pillar for agents, alongside `sql-connector` (relational) and `blob-connector` (object
storage). The wire protocol is a de-facto standard, so this one package covers **MongoDB,
MongoDB Atlas, FerretDB, AWS DocumentDB, and Azure CosmosDB's Mongo API**. Built for the
[Axiom](https://axiomide.com) marketplace.

## Use it from your agent or app

Every node in this package is a **live, auto-scaling API endpoint** on the
[Axiom](https://axiomide.com) marketplace — call it from an AI agent or your
own code, with nothing to self-host. This package is a **generic template**:
bind it to a real MongoDB-wire-protocol deployment via `axiom instance create`
to get a directly-callable Instance (see "Generic + Instance" below).

**📦 See it on the marketplace:**
https://dev.axiomide.com/marketplace/christiangeorgelucas/mongo-connector@0.1.0

**Hook it up to an AI agent (MCP).** Add Axiom's hosted MCP server to any MCP
client and every node becomes a typed tool your agent can call — search the
catalog, inspect a schema, and invoke it directly.

```bash
# Claude Code
claude mcp add --transport http axiom https://api.axiomide.com/mcp \
  --header "Authorization: Bearer $AXIOM_API_KEY"
```

Claude Desktop, Cursor, or any config-based client:

```json
{
  "mcpServers": {
    "axiom": {
      "type": "http",
      "url": "https://api.axiomide.com/mcp",
      "headers": { "Authorization": "Bearer YOUR_AXIOM_API_KEY" }
    }
  }
}
```

### Get started free

Install the CLI:

```bash
# macOS / Linux — Homebrew
brew install axiomide/tap/axiom

# macOS / Linux — install script
curl -fsSL https://raw.githubusercontent.com/AxiomIDE/axiom-releases/main/install.sh | sh
```

**Windows:** download the `windows/amd64` `.zip` from the
[releases page](https://github.com/AxiomIDE/axiom-releases/releases), unzip
it, and put `axiom.exe` on your `PATH`.

Then `axiom version` to verify, `axiom login` (GitHub or Google) to
authenticate, and create an API key under **Console → API Keys**. Docs and
sign-up at **[axiomide.com](https://axiomide.com)**.

## Generic + Instance

Every node here is a **`kind: generic` template** — not directly invocable or placeable in a
flow. Bind it to a real deployment first:

```bash
axiom instance create --generic-package christiangeorgelucas/mongo-connector \
  --generic-node Ping --input-map 'connection.uri="mongodb://your-host:27017/"' \
  --package christiangeorgelucas/my-mongo --node Ping ...
```

Once bound, an Instance's own callers never see connection details — only the
collection-shaped fields (`database`, `collection`, `filter`, `document`, etc). Pin a literal
`connection.uri` for a public/demo deployment, or declare a secret name in the Instance's own
`required_secrets` and pin `connection.uri_secret_name` to it for a private one.

## Nodes

**Unary:**
- `InsertOne` / `InsertMany` — insert document(s), get back `_id`(s) as canonical Extended JSON.
- `FindOne` — filter (+ projection) → one document or `found: false`.
- `Find` — filter + projection + sort + limit + skip → documents + count + `truncated` flag
  (bounded; use `StreamFind` for large results).
- `UpdateOne` / `UpdateMany` — filter + update operators (`$set`, etc.) + upsert → matched/
  modified/upserted counts and id.
- `DeleteOne` / `DeleteMany` — filter → deleted count (idempotent: deleting an absent document
  reports 0, not an error).
- `CountDocuments` — filter → count.
- `Aggregate` — a caller-authored pipeline (JSON array of stages) → results verbatim.
- `ListCollections` / `ListDatabases` — introspection.
- `Ping` — connectivity + server/wire version (+ best-effort implementation guess).

**Pipeline:**
- `StreamFind` — filter/projection/sort → one frame per document off a real server-side
  cursor; the result set is never materialized in memory. The unbounded-result answer.

## Documents travel as JSON

Documents, filters, updates, and pipelines are all plain strings — either ordinary JSON or
[MongoDB canonical Extended JSON](https://www.mongodb.com/docs/manual/reference/mongodb-extended-json/)
(freely mixed in one document), so `ObjectId`/date/int64/decimal128 values round-trip through the
JSON envelope precisely. Every result document comes back the same way, canonically encoded, so
`{"_id": {"$oid": "..."}}` and `{"created": {"$date": "..."}}` are exact and unambiguous.

## Idempotency

Axiom invokes nodes at-least-once. `InsertOne`/`InsertMany` with no caller-supplied `_id` can
duplicate on a retried delivery — supply your own deterministic `_id` for idempotent inserts.
`$set`-only updates are naturally idempotent; `$inc`/`$push` and similar are not. Deletes are
always idempotent (re-deleting an absent document is a successful no-op).

## License

MIT. See [LICENSE](LICENSE).
