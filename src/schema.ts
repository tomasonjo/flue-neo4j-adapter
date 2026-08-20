import {
  FLUE_FORMAT_VERSION,
  PersistedFormatVersionError,
  assertSupportedFlueFormatVersion,
} from '@flue/runtime/adapter';
import { LABELS, first, storageKey } from './internal.js';
import type { Neo4jRunner } from './runner.js';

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
  'CREATE INDEX flue_submission_joined_into IF NOT EXISTS FOR (n:FlueSubmission) ON (n.namespace, n.joinedInto)',
  'CREATE INDEX flue_submission_lease IF NOT EXISTS FOR (n:FlueSubmission) ON (n.namespace, n.status, n.leaseExpiresAt)',
  'CREATE INDEX flue_batch_path_offset IF NOT EXISTS FOR (n:FlueConversationBatch) ON (n.namespace, n.path, n.offset)',
  'CREATE INDEX flue_chunk_submission_order IF NOT EXISTS FOR (n:FlueSubmissionChunk) ON (n.namespace, n.submissionId, n.itemId, n.index)',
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
    const existing = first(
      await tx.query(
        `CYPHER 25
         MATCH (m:FlueMeta {key: $key})
         RETURN m.value AS value`,
        { key: metaKey },
      ),
    );

    if (existing?.value !== null && existing?.value !== undefined) {
      assertSupportedFlueFormatVersion(String(existing.value));
      return;
    }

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
      const adopted = first(
        await tx.query(
          `CYPHER 25
           MATCH (legacy:FlueMeta {key: $legacyKey})
           DELETE legacy
           MERGE (current:FlueMeta {key: $currentKey})
             ON CREATE SET current.namespace = $namespace,
                           current.name = 'format_version',
                           current.value = $version
           RETURN current.value AS value`,
          {
            legacyKey: legacyMetaKey,
            currentKey: metaKey,
            namespace,
            version: String(FLUE_FORMAT_VERSION),
          },
        ),
      );
      assertSupportedFlueFormatVersion(String(adopted?.value));
      return;
    }

    for (const label of LABELS) {
      if (label === 'FlueMeta') continue;
      const populated = first(
        await tx.query(
          `CYPHER 25
           MATCH (n:${label} {namespace: $namespace})
           RETURN count(n) > 0 AS populated`,
          { namespace },
        ),
      );
      if (populated?.populated === true) {
        throw new PersistedFormatVersionError({
          storedVersion: 'unversioned',
          supportedVersion: FLUE_FORMAT_VERSION,
        });
      }
    }

    const row = first(
      await tx.query(
        `CYPHER 25
         MERGE (m:FlueMeta {key: $key})
           ON CREATE SET m.namespace = $namespace,
                         m.name = 'format_version',
                         m.value = $version
         RETURN m.value AS value`,
        {
          key: metaKey,
          namespace,
          version: String(FLUE_FORMAT_VERSION),
        },
      ),
    );
    assertSupportedFlueFormatVersion(String(row?.value));
  });
}
