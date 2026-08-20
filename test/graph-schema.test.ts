import { randomUUID } from 'node:crypto';
import { createAttachmentRef } from '@flue/runtime/adapter';
import neo4jDriver from 'neo4j-driver';
import { afterAll, describe, expect, it } from 'vitest';
import { neo4j } from '../src/index.js';
import type { Neo4jRunner } from '../src/index.js';
import { createDriverRunner } from './neo4j-runner.js';

const uri = process.env.FLUE_NEO4J_TEST_URI;

if (!uri) {
  describe.skip('Neo4j graph schema', () => {
    it('requires FLUE_NEO4J_TEST_URI', () => undefined);
  });
} else {
  const driver = neo4jDriver.driver(
    uri,
    neo4jDriver.auth.basic(
      process.env.FLUE_NEO4J_TEST_USER ?? 'neo4j',
      process.env.FLUE_NEO4J_TEST_PASSWORD ?? 'password',
    ),
  );
  const database = process.env.FLUE_NEO4J_TEST_DATABASE ?? 'neo4j';
  const runner = createDriverRunner(driver, { database }, false);

  afterAll(async () => {
    await driver.close();
  });

  describe('Neo4j graph schema', () => {
    it('persists containment and lineage as relationships without duplicate join properties', async () => {
      const namespace = `graph_${randomUUID()}`;
      const adapter = neo4j(runner, { namespace });
      try {
        await adapter.migrate?.();
        const stores = await adapter.connect();
        const path = 'agents/echo/graph-contract';
        await stores.conversationStreamStore.createStream(path, {
          agentName: 'echo',
          instanceId: 'graph-contract',
        });

        const host = await stores.submissionStore.admitDirect({
          kind: 'direct',
          submissionId: 'host-1',
          agent: 'echo',
          id: 'graph-contract',
          message: { kind: 'user', body: 'Host' },
          acceptedAt: '2026-08-20T00:00:00.000Z',
        });
        await stores.submissionStore.markSubmissionCanonicalReady(host.submissionId);
        await stores.submissionStore.claimSubmission({
          submissionId: host.submissionId,
          attemptId: 'attempt-1',
          ownerId: 'graph-test',
          leaseExpiresAt: Date.now() + 30_000,
        });

        const child = await stores.submissionStore.admitDirect({
          kind: 'direct',
          submissionId: 'child-1',
          agent: 'echo',
          id: 'graph-contract',
          message: {
            kind: 'user',
            body: 'Child',
            attachments: [
              {
                type: 'image',
                data: 'd'.repeat(262_145),
                mimeType: 'image/png',
              },
            ],
          },
          acceptedAt: '2026-08-20T00:00:01.000Z',
        });
        await stores.submissionStore.markSubmissionCanonicalReady(child.submissionId);
        await stores.submissionStore.claimJoinableSubmissions(
          { submissionId: host.submissionId, attemptId: 'attempt-1' },
          'echo',
        );

        const producer = await stores.conversationStreamStore.acquireProducer(
          path,
          'graph-test',
        );
        const batch = await stores.conversationStreamStore.append({
          path,
          producerId: producer.producerId,
          producerEpoch: producer.producerEpoch,
          incarnation: producer.incarnation,
          producerSequence: 0,
          submission: { submissionId: host.submissionId, attemptId: 'attempt-1' },
          records: [
            {
              v: 1,
              id: 'record-1',
              type: 'user_message',
              conversationId: 'conversation-1',
              harness: 'default',
              session: 'default',
              timestamp: '2026-08-20T00:00:02.000Z',
              messageId: 'message-1',
              parentId: null,
              content: [{ type: 'text', text: 'Hello' }],
              submissionId: host.submissionId,
              attemptId: 'attempt-1',
            },
          ],
        });
        await stores.conversationStreamStore.putFoldCheckpoint?.(path, {
          offset: batch.offset,
          incarnation: producer.incarnation,
          formatVersion: 1,
          data: '{"checkpoint":true}',
        });

        const bytes = Uint8Array.from([1, 2, 3]);
        const attachment = await createAttachmentRef({
          id: 'attachment-1',
          mimeType: 'image/png',
          bytes,
        });
        await stores.attachmentStore.put({
          streamPath: path,
          attachment,
          bytes,
          conversationId: 'conversation-1',
        });

        const rows = await runner.query(
          `CYPHER 25
           MATCH (stream:FlueConversationStream {namespace: $namespace})-[:HAS_BATCH]->(
             batch:FlueConversationBatch
           )
           MATCH (host:FlueSubmission {submissionId: $hostId})-[produced:PRODUCED]->(batch)
           MATCH (stream)-[:HAS_CHECKPOINT]->(checkpoint:FlueConversationFoldCheckpoint)
           MATCH (stream)-[:HAS_ATTACHMENT]->(:FlueAttachment)
           MATCH (child:FlueSubmission {submissionId: $childId})-[:HAS_CHUNK]->(
             chunk:FlueSubmissionChunk
           )
           MATCH (child)-[:JOINS]->(host)
           MATCH (child)-[:FOR_STREAM]->(stream)
           RETURN produced.attemptId = $attemptId AS producedByAttempt,
                  count(DISTINCT chunk) > 0 AS hasChunks,
                  batch.path IS NULL AS batchPathRemoved,
                  batch.submissionId IS NULL AS batchSubmissionIdRemoved,
                  batch.attemptId IS NULL AS batchAttemptIdRemoved,
                  checkpoint.path IS NULL AS checkpointPathRemoved,
                  chunk.submissionId IS NULL AS chunkSubmissionIdRemoved,
                  child.joinedInto IS NULL AS joinedIntoRemoved,
                  stream.identityJson IS NULL AS identityJsonRemoved`,
          {
            namespace,
            hostId: host.submissionId,
            childId: child.submissionId,
            attemptId: 'attempt-1',
          },
        );
        expect(rows).toHaveLength(1);
        expect(rows[0]).toEqual({
          producedByAttempt: true,
          hasChunks: true,
          batchPathRemoved: true,
          batchSubmissionIdRemoved: true,
          batchAttemptIdRemoved: true,
          checkpointPathRemoved: true,
          chunkSubmissionIdRemoved: true,
          joinedIntoRemoved: true,
          identityJsonRemoved: true,
        });
      } finally {
        await deleteNamespace(runner, namespace);
      }
    });

    it('rejects property-based stores without mutating them', async () => {
      const namespace = `old_graph_${randomUUID()}`;
      const path = 'agents/echo/old-contract';
      const streamKey = JSON.stringify([namespace, 'stream', path]);
      const identityJson = JSON.stringify({
        agentName: 'echo',
        instanceId: 'old-contract',
      });
      try {
        await runner.query(
          `CYPHER 25
           CREATE (meta:FlueMeta {
             key: $metaKey,
             namespace: $namespace,
             name: 'format_version',
             value: '1'
           })
           CREATE (:FlueConversationStream {
             key: $streamKey,
             namespace: $namespace,
             path: $path,
             identityJson: $identityJson
           })`,
          {
            metaKey: JSON.stringify([namespace, 'format_version']),
            namespace,
            streamKey,
            path,
            identityJson,
          },
        );

        const adapter = neo4j(runner, { namespace });
        await expect(adapter.migrate?.()).rejects.toThrow(
          /requires schema 2.*fresh namespace or clear the old store/i,
        );

        const rows = await runner.query(
          `CYPHER 25
           MATCH (stream:FlueConversationStream {key: $streamKey})
           MATCH (meta:FlueMeta {key: $metaKey})
           RETURN meta.adapterSchemaVersion IS NULL AS markerUnchanged,
                  stream.identityJson = $identityJson AS propertyUnchanged,
                  NOT EXISTS { (stream)-[]-() } AS relationshipsUnchanged`,
          {
            streamKey,
            metaKey: JSON.stringify([namespace, 'format_version']),
            identityJson,
          },
        );
        expect(rows).toEqual([
          {
            markerUnchanged: true,
            propertyUnchanged: true,
            relationshipsUnchanged: true,
          },
        ]);
      } finally {
        await deleteNamespace(runner, namespace);
      }
    });
  });
}

const persistedLabels = [
  'FlueMeta',
  'FlueCounter',
  'FlueSubmission',
  'FlueSubmissionChunk',
  'FlueConversationStream',
  'FlueConversationBatch',
  'FlueConversationFoldCheckpoint',
  'FlueAttachment',
] as const;

async function deleteNamespace(runner: Neo4jRunner, namespace: string): Promise<void> {
  for (const label of persistedLabels) {
    await runner.query(
      `CYPHER 25
       MATCH (n:${label} {namespace: $namespace})
       DETACH DELETE n`,
      { namespace },
    );
  }
}
