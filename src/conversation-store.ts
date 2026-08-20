import { randomUUID } from 'node:crypto';
import {
  ConversationStreamStoreError,
  DEFAULT_READ_LIMIT,
  MAX_READ_LIMIT,
  SUBMISSION_HARNESS_NAME,
  SUBMISSION_SESSION_NAME,
  StreamListenerRegistry,
  clampLimit,
  createSessionStorageKey,
  formatOffset,
  parseOffset,
} from '@flue/runtime/adapter';
import type {
  ConversationFoldCheckpoint,
  ConversationProducerClaim,
  ConversationRecord,
  ConversationStreamIdentity,
  ConversationStreamMeta,
  ConversationStreamReadResult,
  ConversationStreamStore,
} from '@flue/runtime/adapter';
import {
  MAX_BATCH_DATA_LENGTH,
  first,
  integer,
  optionalString,
  oversizedBatchReason,
  storageKey,
  stringValue,
} from './internal.js';
import type { Neo4jRunner, Neo4jTransaction } from './runner.js';

export class Neo4jConversationStreamStore implements ConversationStreamStore {
  private readonly listeners = new StreamListenerRegistry();

  constructor(
    private readonly runner: Neo4jRunner,
    private readonly namespace: string,
  ) {}

  async createStream(path: string, identity: ConversationStreamIdentity): Promise<void> {
    const row = first(
      await this.runner.query(
        `CYPHER 25
         MERGE (s:FlueConversationStream {key: $key})
           ON CREATE SET s.namespace = $namespace,
                         s.path = $path,
                         s.agentName = $agentName,
                         s.instanceId = $instanceId,
                         s.nextOffset = 0,
                         s.producerId = null,
                         s.producerEpoch = 0,
                         s.nextProducerSequence = 0,
                         s.incarnation = $incarnation,
                         s.revision = 0
         WITH s
         OPTIONAL MATCH (submission:FlueSubmission {
           namespace: $namespace,
           sessionKey: $sessionKey
         })
         FOREACH (_ IN CASE WHEN submission IS NULL THEN [] ELSE [1] END |
           MERGE (submission)-[:FOR_STREAM]->(s)
         )
         WITH DISTINCT s
         OPTIONAL MATCH (attachment:FlueAttachment {
           namespace: $namespace,
           streamPath: $path
         })
         FOREACH (_ IN CASE WHEN attachment IS NULL THEN [] ELSE [1] END |
           MERGE (s)-[:HAS_ATTACHMENT]->(attachment)
         )
         RETURN DISTINCT s.agentName AS agentName,
                         s.instanceId AS instanceId`,
        {
          key: this.streamKey(path),
          namespace: this.namespace,
          path,
          agentName: identity.agentName,
          instanceId: identity.instanceId,
          sessionKey: createSessionStorageKey(
            identity.agentName,
            identity.instanceId,
            SUBMISSION_HARNESS_NAME,
            SUBMISSION_SESSION_NAME,
          ),
          incarnation: `inc_${randomUUID()}`,
        },
      ),
    );
    if (row?.agentName !== identity.agentName || row.instanceId !== identity.instanceId) {
      this.fail('create', path, 'Stream identity conflicts.');
    }
  }

  async acquireProducer(path: string, producerId: string): Promise<ConversationProducerClaim> {
    const row = first(
      await this.runner.query(
        `CYPHER 25
         MATCH (s:FlueConversationStream {key: $key})
         SET s.revision = coalesce(s.revision, 0) + 1,
             s.producerId = $producerId,
             s.producerEpoch = s.producerEpoch + 1,
             s.nextProducerSequence = 0
         RETURN s.producerEpoch AS producerEpoch,
                s.nextOffset AS nextOffset,
                s.incarnation AS incarnation`,
        { key: this.streamKey(path), producerId },
      ),
    );
    if (!row) this.fail('acquire_producer', path, 'Stream does not exist.');
    return {
      producerId,
      producerEpoch: integer(row.producerEpoch, 'producer epoch'),
      incarnation: stringValue(row.incarnation, 'stream incarnation'),
      nextProducerSequence: 0,
      offset: formatOffset(integer(row.nextOffset, 'next stream offset') - 1),
    };
  }

  async append(input: {
    path: string;
    producerId: string;
    producerEpoch: number;
    incarnation: string;
    producerSequence: number;
    submission?: { submissionId: string; attemptId: string };
    records: readonly ConversationRecord[];
  }): Promise<{ offset: string }> {
    if (input.records.length === 0) {
      this.fail('append', input.path, 'A canonical batch cannot be empty.');
    }
    const data = JSON.stringify(input.records);
    if (data.length > MAX_BATCH_DATA_LENGTH) {
      this.fail(
        'append',
        input.path,
        oversizedBatchReason(data.length, input.records),
      );
    }

    const result = await this.runner.transaction(async (tx) => {
      const meta = first(
        await tx.query(
          `CYPHER 25
           MATCH (s:FlueConversationStream {key: $key})
           SET s.revision = coalesce(s.revision, 0) + 1
           RETURN s.agentName AS agentName,
                  s.instanceId AS instanceId,
                  s.nextOffset AS nextOffset,
                  s.producerId AS producerId,
                  s.producerEpoch AS producerEpoch,
                  s.nextProducerSequence AS nextProducerSequence,
                  s.incarnation AS incarnation`,
          { key: this.streamKey(input.path) },
        ),
      );
      if (!meta) this.fail('append', input.path, 'Stream does not exist.');
      if (
        meta.producerId !== input.producerId ||
        integer(meta.producerEpoch, 'producer epoch') !== input.producerEpoch ||
        meta.incarnation !== input.incarnation
      ) {
        this.fail('append', input.path, 'Producer ownership is stale.');
      }

      const retry = first(
        await tx.query(
          `CYPHER 25
           MATCH (b:FlueConversationBatch {key: $key})
           MATCH (:FlueConversationStream)-[:HAS_BATCH]->(b)
           OPTIONAL MATCH (submission:FlueSubmission)-[produced:PRODUCED]->(b)
           RETURN b.offset AS offset,
                  b.data AS data,
                  submission.submissionId AS submissionId,
                  produced.attemptId AS attemptId`,
          {
            key: this.producerSequenceKey(
              input.path,
              input.producerId,
              input.producerEpoch,
              input.producerSequence,
            ),
          },
        ),
      );
      if (retry) {
        if (
          retry.data !== data ||
          (retry.submissionId ?? null) !== (input.submission?.submissionId ?? null) ||
          (retry.attemptId ?? null) !== (input.submission?.attemptId ?? null)
        ) {
          this.fail('append', input.path, 'Producer sequence has conflicting content.');
        }
        return {
          offset: formatOffset(integer(retry.offset, 'conversation batch offset')),
          appended: false,
        };
      }

      if (
        integer(meta.nextProducerSequence, 'next producer sequence') !==
        input.producerSequence
      ) {
        this.fail('append', input.path, 'Producer sequence is not the next expected value.');
      }

      await this.assertSubmissionAuthorization(
        tx,
        input.path,
        input.submission,
        input.records,
      );

      const offset = integer(meta.nextOffset, 'next stream offset');
      await tx.query(
        `CYPHER 25
         CREATE (b:FlueConversationBatch {key: $key})
         SET b.namespace = $namespace,
             b.offset = toInteger($offset),
             b.producerId = $producerId,
             b.producerEpoch = toInteger($producerEpoch),
             b.producerSequence = toInteger($producerSequence),
             b.data = $data
         WITH b
         MATCH (s:FlueConversationStream {key: $streamKey})
         MERGE (s)-[:HAS_BATCH]->(b)
         WITH s, b
         OPTIONAL MATCH (submission:FlueSubmission)
         WHERE $submissionKey IS NOT NULL AND submission.key = $submissionKey
         FOREACH (_ IN CASE WHEN submission IS NULL THEN [] ELSE [1] END |
           MERGE (submission)-[:PRODUCED {attemptId: $attemptId}]->(b)
         )
         SET s.nextOffset = s.nextOffset + 1,
             s.nextProducerSequence = s.nextProducerSequence + 1
         RETURN b.offset AS offset`,
        {
          key: this.producerSequenceKey(
            input.path,
            input.producerId,
            input.producerEpoch,
            input.producerSequence,
          ),
          streamKey: this.streamKey(input.path),
          submissionKey:
            input.submission === undefined
              ? null
              : this.submissionKey(input.submission.submissionId),
          namespace: this.namespace,
          offset,
          producerId: input.producerId,
          producerEpoch: input.producerEpoch,
          producerSequence: input.producerSequence,
          data,
          attemptId: input.submission?.attemptId ?? null,
        },
      );
      return { offset: formatOffset(offset), appended: true };
    });

    if (result.appended) this.listeners.notify(input.path);
    return { offset: result.offset };
  }

  async read(
    path: string,
    options?: { offset?: string; limit?: number },
  ): Promise<ConversationStreamReadResult> {
    const meta = await this.getMeta(path);
    if (!meta) {
      return { batches: [], nextOffset: '-1', upToDate: true };
    }

    const rawOffset = options?.offset ?? '-1';
    if (rawOffset === 'now') {
      return { batches: [], nextOffset: meta.nextOffset, upToDate: true };
    }
    const start = parseOffset(rawOffset);
    if (!Number.isSafeInteger(start) || start > parseOffset(meta.nextOffset)) {
      this.fail('read', path, 'Read offset is beyond the canonical stream head.');
    }

    const limit = clampLimit(options?.limit, DEFAULT_READ_LIMIT, MAX_READ_LIMIT);
    const rows = await this.runner.query(
      `CYPHER 25
       MATCH (:FlueConversationStream {key: $streamKey})-[:HAS_BATCH]->(
         b:FlueConversationBatch
       )
       WHERE b.offset > toInteger($start)
       RETURN b.offset AS offset, b.data AS data
       ORDER BY b.offset ASC
       LIMIT toInteger($limit)`,
      {
        streamKey: this.streamKey(path),
        start,
        limit: limit + 1,
      },
    );
    const batches = rows.slice(0, limit).map((row) => ({
      offset: formatOffset(integer(row.offset, 'conversation batch offset')),
      records: JSON.parse(stringValue(row.data, 'conversation batch data')) as ConversationRecord[],
    }));
    return {
      batches,
      nextOffset: batches.at(-1)?.offset ?? formatOffset(start),
      upToDate: rows.length <= limit,
    };
  }

  async getMeta(path: string): Promise<ConversationStreamMeta | null> {
    const row = first(
      await this.runner.query(
        `CYPHER 25
         MATCH (s:FlueConversationStream {key: $key})
         RETURN s.agentName AS agentName,
                s.instanceId AS instanceId,
                s.nextOffset AS nextOffset,
                s.producerId AS producerId,
                s.producerEpoch AS producerEpoch,
                s.nextProducerSequence AS nextProducerSequence,
                s.incarnation AS incarnation`,
        { key: this.streamKey(path) },
      ),
    );
    if (!row) return null;
    return {
      identity: parseIdentity(row, path),
      incarnation: stringValue(row.incarnation, 'stream incarnation'),
      nextOffset: formatOffset(integer(row.nextOffset, 'next stream offset') - 1),
      producerId: optionalString(row.producerId, 'producer id') ?? null,
      producerEpoch: integer(row.producerEpoch, 'producer epoch'),
      nextProducerSequence: integer(
        row.nextProducerSequence,
        'next producer sequence',
      ),
    };
  }

  subscribe(path: string, listener: () => void): () => void {
    return this.listeners.subscribe(path, listener);
  }

  async putFoldCheckpoint(path: string, checkpoint: ConversationFoldCheckpoint): Promise<void> {
    await this.runner.query(
      `CYPHER 25
       MATCH (stream:FlueConversationStream {key: $streamKey})
       MERGE (c:FlueConversationFoldCheckpoint {key: $key})
       SET c.namespace = $namespace,
           c.headOffset = $headOffset,
           c.incarnation = $incarnation,
           c.formatVersion = toInteger($formatVersion),
           c.data = $data
       MERGE (stream)-[:HAS_CHECKPOINT]->(c)`,
      {
        streamKey: this.streamKey(path),
        key: this.checkpointKey(path),
        namespace: this.namespace,
        headOffset: checkpoint.offset,
        incarnation: checkpoint.incarnation,
        formatVersion: checkpoint.formatVersion,
        data: checkpoint.data,
      },
    );
  }

  async getFoldCheckpoint(
    path: string,
    options?: { atOrBefore?: string },
  ): Promise<ConversationFoldCheckpoint | null> {
    const row = first(
      await this.runner.query(
        `CYPHER 25
         MATCH (:FlueConversationStream {key: $streamKey})-[:HAS_CHECKPOINT]->(
           c:FlueConversationFoldCheckpoint {key: $key}
         )
         RETURN c.headOffset AS headOffset,
                c.incarnation AS incarnation,
                c.formatVersion AS formatVersion,
                c.data AS data`,
        { streamKey: this.streamKey(path), key: this.checkpointKey(path) },
      ),
    );
    if (!row) return null;
    const offset = stringValue(row.headOffset, 'checkpoint offset');
    if (
      options?.atOrBefore !== undefined &&
      parseOffset(offset) > parseOffset(options.atOrBefore)
    ) {
      return null;
    }
    return {
      offset,
      incarnation: stringValue(row.incarnation, 'checkpoint incarnation'),
      formatVersion: integer(row.formatVersion, 'checkpoint format version'),
      data: stringValue(row.data, 'checkpoint data'),
    };
  }

  private async assertSubmissionAuthorization(
    tx: Neo4jTransaction,
    path: string,
    submission: { submissionId: string; attemptId: string } | undefined,
    records: readonly ConversationRecord[],
  ): Promise<void> {
    const owned = records.filter(
      (record) => record.submissionId !== undefined || record.attemptId !== undefined,
    );
    if (!submission) {
      if (owned.length > 0) {
        this.fail(
          'append',
          path,
          'Submission-owned records require an attempt authorization.',
        );
      }
      return;
    }

    for (const record of owned) {
      if (
        record.submissionId === submission.submissionId &&
        record.attemptId === submission.attemptId
      ) {
        continue;
      }
      if (record.attemptId === submission.attemptId && record.submissionId !== undefined) {
        const delivery = first(
          await tx.query(
            `CYPHER 25
             MATCH (s:FlueSubmission {key: $key})
             OPTIONAL MATCH (s)-[:JOINS]->(host:FlueSubmission)
             RETURN s.status AS status,
                    host.submissionId AS joinedInto`,
            { key: this.submissionKey(record.submissionId) },
          ),
        );
        if (
          (delivery?.status === 'joining' || delivery?.status === 'joined') &&
          delivery.joinedInto === submission.submissionId
        ) {
          continue;
        }
      }
      this.fail(
        'append',
        path,
        'Record ownership does not match the authorized submission attempt.',
      );
    }

    const row = first(
      await tx.query(
        `CYPHER 25
         MATCH (s:FlueSubmission {key: $key})-[:FOR_STREAM]->(
           :FlueConversationStream {key: $streamKey}
         )
         SET s.revision = coalesce(s.revision, 0) + 1
         RETURN s.status AS status,
                s.attemptId AS attemptId,
                s.settlementRecordId AS settlementRecordId,
                s.settlementRecord AS settlementRecord`,
        {
          key: this.submissionKey(submission.submissionId),
          streamKey: this.streamKey(path),
        },
      ),
    );
    const terminalizingSettlement =
      row?.status === 'terminalizing' &&
      records.length === 1 &&
      owned.length === 1 &&
      owned[0]?.type === 'submission_settled' &&
      row.settlementRecordId === owned[0].id &&
      row.settlementRecord === JSON.stringify(owned[0]);

    if (
      !row ||
      (row.status !== 'running' && !terminalizingSettlement) ||
      row.attemptId !== submission.attemptId
    ) {
      this.fail(
        'append',
        path,
        'Submission attempt no longer owns work for this agent instance.',
      );
    }
  }

  private streamKey(path: string): string {
    return storageKey(this.namespace, 'stream', path);
  }

  private checkpointKey(path: string): string {
    return storageKey(this.namespace, 'checkpoint', path);
  }

  private producerSequenceKey(
    path: string,
    producerId: string,
    producerEpoch: number,
    producerSequence: number,
  ): string {
    return storageKey(
      this.namespace,
      'batch',
      path,
      producerId,
      producerEpoch,
      producerSequence,
    );
  }

  private submissionKey(submissionId: string): string {
    return storageKey(this.namespace, 'submission', submissionId);
  }

  private fail(operation: string, path: string, reason: string): never {
    throw new ConversationStreamStoreError({ operation, path, reason });
  }
}

function parseIdentity(
  row: Record<string, unknown>,
  path: string,
): ConversationStreamIdentity {
  if (typeof row.agentName !== 'string' || typeof row.instanceId !== 'string') {
    throw new ConversationStreamStoreError({
      operation: 'get_meta',
      path,
      reason: 'Persisted stream identity is malformed.',
    });
  }
  return { agentName: row.agentName, instanceId: row.instanceId };
}
