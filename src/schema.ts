import {
  FLUE_FORMAT_VERSION,
  PersistedFormatVersionError,
  assertSupportedFlueFormatVersion,
} from '@flue/runtime/adapter';
import { LABELS, first, storageKey } from './internal.js';
import type { Neo4jRunner, Neo4jTransaction } from './runner.js';

const ADAPTER_SCHEMA_VERSION = '2';

const schemaStatements = [
  'CREATE CONSTRAINT flue_meta_key IF NOT EXISTS FOR (n:FlueMeta) REQUIRE n.key IS UNIQUE',
  'CREATE CONSTRAINT flue_counter_key IF NOT EXISTS FOR (n:FlueCounter) REQUIRE n.key IS UNIQUE',
  'CREATE CONSTRAINT flue_submission_key IF NOT EXISTS FOR (n:FlueSubmission) REQUIRE n.key IS UNIQUE',
  'CREATE CONSTRAINT flue_submission_chunk_key IF NOT EXISTS FOR (n:FlueSubmissionChunk) REQUIRE n.key IS UNIQUE',
  'CREATE CONSTRAINT flue_conversation_stream_key IF NOT EXISTS FOR (n:FlueConversationStream) REQUIRE n.key IS UNIQUE',
  'CREATE CONSTRAINT flue_conversation_batch_key IF NOT EXISTS FOR (n:FlueConversationBatch) REQUIRE n.key IS UNIQUE',
  'CREATE CONSTRAINT flue_conversation_checkpoint_key IF NOT EXISTS FOR (n:FlueConversationFoldCheckpoint) REQUIRE n.key IS UNIQUE',
  'CREATE CONSTRAINT flue_attachment_key IF NOT EXISTS FOR (n:FlueAttachment) REQUIRE n.key IS UNIQUE',
  'CREATE INDEX flue_submission_status_sequence IF NOT EXISTS FOR (n:FlueSubmission) ON (n.namespace, n.status, n.sequence)',
  'CREATE INDEX flue_submission_session_status_sequence IF NOT EXISTS FOR (n:FlueSubmission) ON (n.namespace, n.sessionKey, n.status, n.sequence)',
  'CREATE INDEX flue_submission_lease IF NOT EXISTS FOR (n:FlueSubmission) ON (n.namespace, n.status, n.leaseExpiresAt)',
] as const;

export async function ensureSchema(runner: Neo4jRunner, namespace: string): Promise<void> {
  // Neo4j schema statements are intentionally issued one at a time outside an
  // explicit transaction. The runner's top-level query method must be auto-commit.
  for (const statement of schemaStatements) {
    await runner.query(`CYPHER 25\n${statement}`);
  }

  await runner.transaction(async (tx) => {
    const metaKey = storageKey(namespace, 'format_version');
    const legacyMetaKey = storageKey(namespace, 'schema_version');
    let format = first(
      await tx.query(
        `CYPHER 25
         MATCH (m:FlueMeta {key: $key})
         RETURN m.value AS value,
                m.adapterSchemaVersion AS adapterSchemaVersion`,
        { key: metaKey },
      ),
    );

    if (format?.value === null || format?.value === undefined) {
      const legacy = first(
        await tx.query(
          `CYPHER 25
           MATCH (m:FlueMeta {key: $key})
           RETURN m.value AS value`,
          { key: legacyMetaKey },
        ),
      );

      if (legacy?.value !== null && legacy?.value !== undefined) {
        if (String(legacy.value) !== '8') {
          throw new PersistedFormatVersionError({
            storedVersion: String(legacy.value),
            supportedVersion: FLUE_FORMAT_VERSION,
          });
        }
        if (await hasPersistedData(tx, namespace)) {
          throw unsupportedAdapterSchema(namespace, 'legacy');
        }

        // Flue's adapter contract requires adoption of its historical empty-store
        // metadata stamp. No application data or adapter schema is migrated.
        format = first(
          await tx.query(
            `CYPHER 25
             MATCH (legacy:FlueMeta {key: $legacyKey})
             DELETE legacy
             MERGE (current:FlueMeta {key: $currentKey})
               ON CREATE SET current.namespace = $namespace,
                             current.name = 'format_version',
                             current.value = $version,
                             current.adapterSchemaVersion = $adapterSchemaVersion
             RETURN current.value AS value,
                    current.adapterSchemaVersion AS adapterSchemaVersion`,
            {
              legacyKey: legacyMetaKey,
              currentKey: metaKey,
              namespace,
              version: String(FLUE_FORMAT_VERSION),
              adapterSchemaVersion: ADAPTER_SCHEMA_VERSION,
            },
          ),
        );
      } else {
        if (await hasPersistedData(tx, namespace)) {
          throw new PersistedFormatVersionError({
            storedVersion: 'unversioned',
            supportedVersion: FLUE_FORMAT_VERSION,
          });
        }

        format = first(
          await tx.query(
            `CYPHER 25
             MERGE (m:FlueMeta {key: $key})
               ON CREATE SET m.namespace = $namespace,
                             m.name = 'format_version',
                             m.value = $version,
                             m.adapterSchemaVersion = $adapterSchemaVersion
             RETURN m.value AS value,
                    m.adapterSchemaVersion AS adapterSchemaVersion`,
            {
              key: metaKey,
              namespace,
              version: String(FLUE_FORMAT_VERSION),
              adapterSchemaVersion: ADAPTER_SCHEMA_VERSION,
            },
          ),
        );
      }
    }

    assertSupportedFlueFormatVersion(String(format?.value));
    if (String(format?.adapterSchemaVersion) !== ADAPTER_SCHEMA_VERSION) {
      throw unsupportedAdapterSchema(namespace, format?.adapterSchemaVersion);
    }
  });
}

async function hasPersistedData(
  tx: Neo4jTransaction,
  namespace: string,
): Promise<boolean> {
  for (const label of LABELS) {
    if (label === 'FlueMeta') continue;
    const row = first(
      await tx.query(
        `CYPHER 25
         MATCH (n:${label} {namespace: $namespace})
         RETURN count(n) > 0 AS populated`,
        { namespace },
      ),
    );
    if (row?.populated === true) return true;
  }
  return false;
}

function unsupportedAdapterSchema(namespace: string, storedVersion: unknown): TypeError {
  const version =
    storedVersion === null || storedVersion === undefined
      ? 'unversioned'
      : String(storedVersion);
  return new TypeError(
    `Neo4j Flue namespace "${namespace}" uses unsupported adapter schema ` +
      `"${version}"; this adapter requires schema ${ADAPTER_SCHEMA_VERSION}. ` +
      'Use a fresh namespace or clear the old store.',
  );
}
