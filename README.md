# `flue-neo4j-adapter`

Neo4j-backed durable persistence for [Flue](https://flueframework.com/) applications on the Node.js target.

The adapter implements Flue's complete persistence contract:

- accepted direct and dispatch submissions, including queue ordering, claims, leases, joins, and settlement obligations;
- fenced, ordered, append-only canonical conversation streams;
- optional conversation fold checkpoints;
- immutable attachment bytes with digest verification;
- Flue format-version stamping and adapter-schema validation.

It stores Flue runtime state, not your application's business graph. Flue still requires one live Node owner for each agent instance; sharing Neo4j across replicas does not enable active-active execution of one instance.

## Requirements

- Node.js 22.19 or newer (matching Flue 2.0.3)
- Neo4j 2025.01 or newer with Cypher 25
- `@flue/runtime` 2.0.3
- a Neo4j account allowed to create constraints and indexes during startup migrations

The package follows Flue's bring-your-own-driver pattern. It does not bundle a Neo4j driver.

## Install

```sh
npm install flue-neo4j-adapter neo4j-driver
```

## Configure Flue

Create `src/db.ts` and default-export the adapter. This complete example wraps the official `neo4j-driver`:

```ts
import { neo4j, type Neo4jParameters, type Neo4jRow } from 'flue-neo4j-adapter';
import neo4jDriver, {
  type ManagedTransaction,
  type QueryResult,
} from 'neo4j-driver';

const driver = neo4jDriver.driver(
  process.env.NEO4J_URI!,
  neo4jDriver.auth.basic(
    process.env.NEO4J_USERNAME!,
    process.env.NEO4J_PASSWORD!,
  ),
);
const database = process.env.NEO4J_DATABASE ?? 'neo4j';

const rows = (result: QueryResult): Neo4jRow[] =>
  result.records.map((record) => record.toObject());

const params = (value?: Neo4jParameters): Record<string, unknown> =>
  (value ?? {}) as Record<string, unknown>;

const queryInTransaction = async (
  tx: ManagedTransaction,
  cypher: string,
  parameters?: Neo4jParameters,
) => rows(await tx.run(cypher, params(parameters)));

export default neo4j(
  {
    // Top-level queries are auto-commit so migrate() can issue schema commands.
    query: async (cypher, parameters) => {
      const session = driver.session({ database });
      try {
        return rows(await session.run(cypher, params(parameters)));
      } finally {
        await session.close();
      }
    },

    // executeWrite retries transient failures and keeps every callback query
    // on one transaction, which Flue's atomic store operations require.
    transaction: async (fn) => {
      const session = driver.session({ database });
      try {
        return await session.executeWrite((tx) =>
          fn({
            query: (cypher, parameters) =>
              queryInTransaction(tx, cypher, parameters),
          }),
        );
      } finally {
        await session.close();
      }
    },

    close: () => driver.close(),
  },
  { namespace: 'my-flue-app' },
);
```

Set these variables at runtime:

```dotenv
NEO4J_URI=neo4j+s://example.databases.neo4j.io
NEO4J_USERNAME=neo4j
NEO4J_PASSWORD=replace-me
NEO4J_DATABASE=neo4j
```

Flue discovers `src/db.ts`, calls `migrate()` once, and then calls `connect()`. There is no separate migration command.

## Runner contract

`neo4j(runner, options?)` accepts three driver operations:

- `query(cypher, parameters)` runs a top-level auto-commit statement and returns records as plain objects. It must support both reads and writes.
- `transaction(fn)` runs `fn` in one retryable write transaction, commits on resolve, and rolls back on throw. The callback's `query` method must remain on that same transaction.
- `close()` releases the driver and its connection pool.

The adapter accepts native Neo4j integer values in returned rows, converts Flue byte arrays to Bolt `Int8Array` parameters, and uses `toInteger(...)` for persisted numeric parameters. The official driver does not need `disableLosslessIntegers`.

## Namespace isolation

The optional `namespace` scopes every key and query inside one Neo4j database. It defaults to `default`. Use a stable, distinct namespace for each Flue deployment that shares the database:

```ts
neo4j(runner, { namespace: 'support-production' });
```

Changing the namespace selects an empty logical store; it does not migrate or copy data from the old namespace.

## Stored graph model

The adapter creates constraints for these labels and supporting indexes for global queue access:

| Label | Purpose |
| --- | --- |
| `FlueMeta` | Flue format-version stamp |
| `FlueCounter` | Atomic submission admission sequence |
| `FlueSubmission` | Durable submission ledger and coordination state |
| `FlueSubmissionChunk` | Oversized submitted attachment chunks |
| `FlueConversationStream` | Stream identity, producer fence, and head |
| `FlueConversationBatch` | Immutable canonical record batches |
| `FlueConversationFoldCheckpoint` | Replay acceleration cache |
| `FlueAttachment` | Immutable external attachment bytes |

Containment and lineage are represented by relationships:

| Pattern | Meaning |
| --- | --- |
| `(stream)-[:HAS_BATCH]->(batch)` | Canonical batches owned by a conversation stream |
| `(stream)-[:HAS_CHECKPOINT]->(checkpoint)` | Current replay checkpoint for a stream |
| `(stream)-[:HAS_ATTACHMENT]->(attachment)` | Attachments associated with an existing stream |
| `(submission)-[:HAS_CHUNK]->(chunk)` | Oversized payload chunks owned by a submission |
| `(submission)-[:FOR_STREAM]->(stream)` | Submission work targeting an agent conversation |
| `(submission)-[:JOINS]->(host)` | A queued submission absorbed by a live host submission |
| `(submission)-[:PRODUCED {attemptId}]->(batch)` | Attempt that produced a canonical batch |

The relationships are authoritative for batch paths, checkpoint paths, chunk ownership,
joined-submission lineage, and produced-batch ownership, so those values are not duplicated
as child-node properties. `namespace` remains on every node because it is the isolation,
corruption-detection, and cleanup key. Submission `sessionKey`, `status`, and `sequence`
remain properties because Flue's global durable queue needs indexed access to them.

Attachments retain `streamPath` because Flue's attachment-store contract permits independent
puts before a stream exists; `HAS_ATTACHMENT` is added immediately when the stream exists or
when it is later created.

All logical identities use constrained synthetic keys containing the namespace. The submission
and stream stores take write locks before testing lifecycle predicates, and multi-node changes
use one managed transaction. Fresh namespaces are stamped directly with adapter schema version
`2`. Earlier property-based stores are rejected rather than migrated; select a new namespace or
clear the old store.

## Test

Unit tests and build checks do not need a database:

```sh
npm test
npm run check:types
npm run build
```

The integration suite runs Flue's three official adapter contract suites plus relationship-shape
and old-schema rejection tests against a real Neo4j database:

```sh
FLUE_NEO4J_TEST_URI=neo4j://localhost:7687 \
FLUE_NEO4J_TEST_USER=neo4j \
FLUE_NEO4J_TEST_PASSWORD=password \
FLUE_NEO4J_TEST_DATABASE=neo4j \
npm run test:integration
```

Each test uses a unique namespace and removes only that namespace's nodes afterward. Constraints and indexes are intentionally retained.

See Flue's [database guide](https://flueframework.com/docs/guide/database/), [Data Persistence API](https://flueframework.com/docs/reference/data-persistence-api/), and the [`@flue/postgres` package](https://www.npmjs.com/package/@flue/postgres) for the ecosystem-adapter conventions this package follows.
