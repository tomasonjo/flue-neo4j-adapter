import { randomUUID } from 'node:crypto';
import {
  DURABILITY_DEFAULT_MAX_ATTEMPTS,
  DURABILITY_DEFAULT_TIMEOUT_MS,
  LEASE_DURATION_MS,
  admitSubmissionWithBackend,
  createDispatchAgentSubmissionInput,
  hydratePersistedSubmissionAttachments,
  isSubmissionPayload,
  parseSessionStorageKey,
} from '@flue/runtime/adapter';
import type {
  AgentDispatchAdmission,
  AgentSubmission,
  AgentSubmissionInput,
  AgentSubmissionStore,
  DispatchInput,
  SubmissionAttemptRef,
  SubmissionChunkRow,
  SubmissionClaimRef,
  SubmissionDurability,
  SubmissionSettlementObligation,
} from '@flue/runtime/adapter';
import {
  first,
  integer,
  optionalInteger,
  optionalString,
  storageKey,
  stringValue,
} from './internal.js';
import type { Neo4jRow, Neo4jTransaction, Neo4jRunner } from './runner.js';

const unsettledStatuses = ['queued', 'running', 'terminalizing', 'joining', 'joined'] as const;

const submissionProjection = (alias = 's') => `
  ${alias}.sequence AS sequence,
  ${alias}.submissionId AS submissionId,
  ${alias}.sessionKey AS sessionKey,
  ${alias}.kind AS kind,
  ${alias}.payload AS payload,
  ${alias}.status AS status,
  ${alias}.acceptedAt AS acceptedAt,
  ${alias}.canonicalReadyAt AS canonicalReadyAt,
  ${alias}.attemptId AS attemptId,
  ${alias}.inputAppliedAt AS inputAppliedAt,
  ${alias}.abortRequestedAt AS abortRequestedAt,
  ${alias}.startedAt AS startedAt,
  head(COLLECT {
    MATCH (${alias})-[:JOINS]->(joinedHost:FlueSubmission)
    RETURN joinedHost.submissionId
  }) AS joinedInto,
  ${alias}.error AS error,
  ${alias}.settledAt AS settledAt,
  ${alias}.attemptCount AS attemptCount,
  ${alias}.maxAttempts AS maxAttempts,
  ${alias}.timeoutAt AS timeoutAt,
  ${alias}.ownerId AS ownerId,
  ${alias}.leaseExpiresAt AS leaseExpiresAt`;

export class Neo4jSubmissionStore implements AgentSubmissionStore {
  constructor(
    private readonly runner: Neo4jRunner,
    private readonly namespace: string,
  ) {}

  async getSubmission(submissionId: string): Promise<AgentSubmission | null> {
    return this.runner.transaction(async (tx) => {
      const row = first(
        await tx.query(
          `CYPHER 25
           MATCH (s:FlueSubmission {key: $key})
           RETURN ${submissionProjection()}`,
          { key: this.submissionKey(submissionId) },
        ),
      );
      return row ? this.parseSubmission(row, await this.readChunks(tx, submissionId)) : null;
    });
  }

  async hasUnsettledSubmissions(): Promise<boolean> {
    const row = first(
      await this.runner.query(
        `CYPHER 25
         MATCH (s:FlueSubmission {namespace: $namespace})
         WHERE s.status IN $statuses
         RETURN count(s) > 0 AS present`,
        { namespace: this.namespace, statuses: unsettledStatuses },
      ),
    );
    return row?.present === true;
  }

  async listRunnableSubmissions(): Promise<AgentSubmission[]> {
    return this.runner.transaction(async (tx) => {
      const rows = await tx.query(
        `CYPHER 25
         MATCH (s:FlueSubmission {namespace: $namespace, status: 'queued'})
         WHERE s.canonicalReadyAt IS NOT NULL
           AND NOT EXISTS {
             MATCH (earlier:FlueSubmission {namespace: $namespace})
             WHERE earlier.sessionKey = s.sessionKey
               AND earlier.status IN $statuses
               AND earlier.sequence < s.sequence
           }
         RETURN ${submissionProjection()}
         ORDER BY s.sequence ASC`,
        { namespace: this.namespace, statuses: unsettledStatuses },
      );
      return this.parseOperationalRows(rows, 'queued', tx);
    });
  }

  async listUnreadySubmissions(): Promise<AgentSubmission[]> {
    return this.runner.transaction(async (tx) => {
      const rows = await tx.query(
        `CYPHER 25
         MATCH (s:FlueSubmission {namespace: $namespace, status: 'queued'})
         WHERE s.canonicalReadyAt IS NULL
         RETURN ${submissionProjection()}
         ORDER BY s.sequence ASC`,
        { namespace: this.namespace },
      );
      return this.parseOperationalRows(rows, 'queued', tx);
    });
  }

  async listRunningSubmissions(): Promise<AgentSubmission[]> {
    return this.runner.transaction(async (tx) => {
      const rows = await tx.query(
        `CYPHER 25
         MATCH (s:FlueSubmission {namespace: $namespace, status: 'running'})
         RETURN ${submissionProjection()}
         ORDER BY s.sequence ASC`,
        { namespace: this.namespace },
      );
      return this.parseOperationalRows(rows, 'active', tx);
    });
  }

  async listPendingSubmissionSettlements(): Promise<SubmissionSettlementObligation[]> {
    const rows = await this.runner.query(
      `CYPHER 25
       MATCH (s:FlueSubmission {namespace: $namespace, status: 'terminalizing'})
       RETURN s.submissionId AS submissionId,
              s.sessionKey AS sessionKey,
              s.attemptId AS attemptId,
              s.settlementRecordId AS recordId,
              s.settlementRecord AS record
       ORDER BY s.sequence ASC`,
      { namespace: this.namespace },
    );
    return rows.map(parseSettlementObligation);
  }

  async replaceSubmissionAttempt(
    attempt: SubmissionAttemptRef,
    nextAttemptId: string,
    lease?: { ownerId: string; leaseExpiresAt: number },
  ): Promise<AgentSubmission | null> {
    return this.runner.transaction(async (tx) => {
      const row = first(
        await tx.query(
          `CYPHER 25
           MATCH (s:FlueSubmission {key: $key})
           SET s.revision = coalesce(s.revision, 0) + 1
           WITH s
           WHERE s.status = 'running' AND s.attemptId = $attemptId
           SET s.attemptId = $nextAttemptId,
               s.startedAt = toInteger($now),
               s.attemptCount = s.attemptCount + 1,
               s.ownerId = CASE WHEN $hasLease THEN $ownerId ELSE s.ownerId END,
               s.leaseExpiresAt = CASE WHEN $hasLease THEN toInteger($leaseExpiresAt) ELSE s.leaseExpiresAt END
           RETURN ${submissionProjection()}`,
          {
            key: this.submissionKey(attempt.submissionId),
            attemptId: attempt.attemptId,
            nextAttemptId,
            now: Date.now(),
            hasLease: lease !== undefined,
            ownerId: lease?.ownerId ?? null,
            leaseExpiresAt: lease?.leaseExpiresAt ?? 0,
          },
        ),
      );
      return row
        ? this.parseSubmission(row, await this.readChunks(tx, attempt.submissionId))
        : null;
    });
  }

  async admitDispatch(input: DispatchInput): Promise<AgentDispatchAdmission> {
    return this.admit(createDispatchAgentSubmissionInput(input));
  }

  async admitDirect(input: AgentSubmissionInput): Promise<AgentSubmission> {
    const admission = await this.admit(input);
    if (admission.kind !== 'submission') {
      throw new Error('[flue] Internal direct admission returned an unexpected result.');
    }
    return admission.submission;
  }

  async markSubmissionCanonicalReady(submissionId: string): Promise<AgentSubmission | null> {
    return this.runner.transaction(async (tx) => {
      const row = first(
        await tx.query(
          `CYPHER 25
           MATCH (s:FlueSubmission {key: $key})
           SET s.revision = coalesce(s.revision, 0) + 1
           WITH s
           WHERE s.status = 'queued'
           SET s.canonicalReadyAt = coalesce(s.canonicalReadyAt, toInteger($now))
           RETURN ${submissionProjection()}`,
          { key: this.submissionKey(submissionId), now: Date.now() },
        ),
      );
      return row ? this.parseSubmission(row, await this.readChunks(tx, submissionId)) : null;
    });
  }

  async claimSubmission(claim: SubmissionClaimRef): Promise<AgentSubmission | null> {
    const now = Date.now();
    return this.runner.transaction(async (tx) => {
      const row = first(
        await tx.query(
          `CYPHER 25
           MATCH (s:FlueSubmission {key: $key})
           SET s.revision = coalesce(s.revision, 0) + 1
           WITH s
           WHERE s.status = 'queued'
             AND s.canonicalReadyAt IS NOT NULL
             AND NOT EXISTS {
               MATCH (earlier:FlueSubmission {namespace: $namespace})
               WHERE earlier.sessionKey = s.sessionKey
                 AND earlier.status IN $statuses
                 AND earlier.sequence < s.sequence
             }
           SET s.status = 'running',
               s.attemptId = $attemptId,
               s.startedAt = toInteger($now),
               s.attemptCount = s.attemptCount + 1,
               s.maxAttempts = toInteger($maxAttempts),
               s.timeoutAt = CASE WHEN s.timeoutAt = 0 THEN toInteger($timeoutAt) ELSE s.timeoutAt END,
               s.ownerId = $ownerId,
               s.leaseExpiresAt = toInteger($leaseExpiresAt)
           RETURN ${submissionProjection()}`,
          {
            key: this.submissionKey(claim.submissionId),
            namespace: this.namespace,
            statuses: unsettledStatuses,
            attemptId: claim.attemptId,
            now,
            maxAttempts: DURABILITY_DEFAULT_MAX_ATTEMPTS,
            timeoutAt: now + DURABILITY_DEFAULT_TIMEOUT_MS,
            ownerId: claim.ownerId,
            leaseExpiresAt: claim.leaseExpiresAt,
          },
        ),
      );
      return row
        ? this.parseSubmission(row, await this.readChunks(tx, claim.submissionId))
        : null;
    });
  }

  async markSubmissionInputApplied(
    attempt: SubmissionAttemptRef,
    durability?: SubmissionDurability,
  ): Promise<boolean> {
    const now = Date.now();
    const rows = await this.runner.query(
      `CYPHER 25
       MATCH (s:FlueSubmission {key: $key})
       SET s.revision = coalesce(s.revision, 0) + 1
       WITH s
       WHERE s.status = 'running' AND s.attemptId = $attemptId
       WITH s, s.inputAppliedAt IS NULL AS firstApplication
       SET s.inputAppliedAt = coalesce(s.inputAppliedAt, toInteger($now)),
           s.maxAttempts = CASE WHEN firstApplication THEN toInteger($maxAttempts) ELSE s.maxAttempts END,
           s.timeoutAt = CASE WHEN firstApplication THEN toInteger($timeoutAt) ELSE s.timeoutAt END
       RETURN s.submissionId AS submissionId`,
      {
        key: this.submissionKey(attempt.submissionId),
        attemptId: attempt.attemptId,
        now,
        maxAttempts: durability?.maxAttempts ?? DURABILITY_DEFAULT_MAX_ATTEMPTS,
        timeoutAt: durability?.timeoutAt ?? now + DURABILITY_DEFAULT_TIMEOUT_MS,
      },
    );
    return rows.length > 0;
  }

  async requestSessionAbort(sessionKey: string): Promise<string[]> {
    const rows = await this.runner.query(
      `CYPHER 25
       MATCH (s:FlueSubmission {namespace: $namespace, sessionKey: $sessionKey})
       WHERE s.status IN $statuses
       SET s.revision = coalesce(s.revision, 0) + 1,
           s.abortRequestedAt = coalesce(s.abortRequestedAt, toInteger($now))
       RETURN s.submissionId AS submissionId
       ORDER BY s.sequence ASC`,
      {
        namespace: this.namespace,
        sessionKey,
        statuses: ['queued', 'running', 'joining', 'joined'],
        now: Date.now(),
      },
    );
    return rows.map((row) => stringValue(row.submissionId, 'submission id'));
  }

  async requeueSubmission(attempt: SubmissionAttemptRef): Promise<boolean> {
    const rows = await this.runner.query(
      `CYPHER 25
       MATCH (s:FlueSubmission {key: $key})
       SET s.revision = coalesce(s.revision, 0) + 1
       WITH s
       WHERE s.status = 'running' AND s.attemptId = $attemptId
       SET s.status = 'queued',
           s.attemptId = null,
           s.inputAppliedAt = null,
           s.startedAt = null,
           s.ownerId = null,
           s.leaseExpiresAt = 0
       RETURN s.submissionId AS submissionId`,
      { key: this.submissionKey(attempt.submissionId), attemptId: attempt.attemptId },
    );
    return rows.length > 0;
  }

  async reserveSubmissionSettlement(
    attempt: SubmissionAttemptRef,
    settlement: { recordId: string; record: SubmissionSettlementObligation['record'] },
  ): Promise<SubmissionSettlementObligation | null> {
    if (settlement.record.id !== settlement.recordId) return null;
    const data = JSON.stringify(settlement.record);

    return this.runner.transaction(async (tx) => {
      const updated = first(
        await tx.query(
          `CYPHER 25
           MATCH (s:FlueSubmission {key: $key})
           SET s.revision = coalesce(s.revision, 0) + 1
           WITH s
           OPTIONAL MATCH (s)-[:JOINS]->(host:FlueSubmission)
           FOREACH (_ IN CASE WHEN host IS NULL THEN [] ELSE [1] END |
             SET host.revision = coalesce(host.revision, 0) + 1
           )
           WITH s, host
           WHERE s.settlementRecordId IS NULL
             AND (
               (s.status = 'running' AND s.attemptId = $attemptId AND s.ownerId IS NOT NULL)
               OR
               (s.status = 'joined' AND host.status = 'running' AND host.attemptId = $attemptId)
             )
           SET s.status = 'terminalizing',
               s.settlementRecordId = $recordId,
               s.settlementRecord = $record,
               s.attemptId = $attemptId,
               s.startedAt = coalesce(s.startedAt, toInteger($now))
           RETURN s.submissionId AS submissionId,
                  s.sessionKey AS sessionKey,
                  s.attemptId AS attemptId,
                  s.settlementRecordId AS recordId,
                  s.settlementRecord AS record`,
          {
            key: this.submissionKey(attempt.submissionId),
            attemptId: attempt.attemptId,
            recordId: settlement.recordId,
            record: data,
            now: Date.now(),
          },
        ),
      );
      if (updated) return parseSettlementObligation(updated);

      const existing = first(
        await tx.query(
          `CYPHER 25
           MATCH (s:FlueSubmission {key: $key, status: 'terminalizing'})
           WHERE s.attemptId = $attemptId
           RETURN s.submissionId AS submissionId,
                  s.sessionKey AS sessionKey,
                  s.attemptId AS attemptId,
                  s.settlementRecordId AS recordId,
                  s.settlementRecord AS record`,
          { key: this.submissionKey(attempt.submissionId), attemptId: attempt.attemptId },
        ),
      );
      return existing?.recordId === settlement.recordId && existing.record === data
        ? parseSettlementObligation(existing)
        : null;
    });
  }

  async finalizeSubmissionSettlement(
    attempt: SubmissionAttemptRef,
    recordId: string,
    options?: { errorMessage?: string },
  ): Promise<boolean> {
    return this.runner.transaction(async (tx) => {
      const pending = first(
        await tx.query(
          `CYPHER 25
           MATCH (s:FlueSubmission {key: $key})
           SET s.revision = coalesce(s.revision, 0) + 1
           WITH s
           WHERE s.status = 'terminalizing'
             AND s.attemptId = $attemptId
             AND s.settlementRecordId = $recordId
           RETURN s.settlementRecord AS record`,
          {
            key: this.submissionKey(attempt.submissionId),
            attemptId: attempt.attemptId,
            recordId,
          },
        ),
      );
      if (!pending) return false;

      const record = JSON.parse(stringValue(pending.record, 'settlement record')) as {
        outcome: string;
        error?: { message?: string };
      };
      const errorMessage =
        record.outcome === 'completed'
          ? null
          : (options?.errorMessage ?? record.error?.message ?? 'The submission did not complete.');

      const updated = await tx.query(
        `CYPHER 25
         MATCH (s:FlueSubmission {key: $key})
         WHERE s.status = 'terminalizing'
           AND s.attemptId = $attemptId
           AND s.settlementRecordId = $recordId
         SET s.status = 'settled', s.settledAt = toInteger($now), s.error = $error
         RETURN s.submissionId AS submissionId`,
        {
          key: this.submissionKey(attempt.submissionId),
          attemptId: attempt.attemptId,
          recordId,
          now: Date.now(),
          error: errorMessage,
        },
      );
      if (updated.length === 0) return false;
      await this.settleJoinedSubmissions(tx, attempt.submissionId, errorMessage);
      return true;
    });
  }

  completeSubmission(attempt: SubmissionAttemptRef): Promise<boolean> {
    return this.settleRunning(attempt, null);
  }

  failSubmission(attempt: SubmissionAttemptRef, error: unknown): Promise<boolean> {
    return this.settleRunning(attempt, error instanceof Error ? error.message : String(error));
  }

  async settleQueuedSubmission(
    submissionId: string,
    _outcome: 'failed' | 'aborted',
    error: unknown,
  ): Promise<boolean> {
    const rows = await this.runner.query(
      `CYPHER 25
       MATCH (s:FlueSubmission {key: $key})
       SET s.revision = coalesce(s.revision, 0) + 1
       WITH s
       WHERE s.status = 'queued'
       SET s.status = 'settled', s.settledAt = toInteger($now), s.error = $error
       RETURN s.submissionId AS submissionId`,
      {
        key: this.submissionKey(submissionId),
        now: Date.now(),
        error: error instanceof Error ? error.message : String(error),
      },
    );
    return rows.length > 0;
  }

  async claimJoinableSubmissions(
    host: SubmissionAttemptRef,
    agentName: string,
  ): Promise<AgentSubmission[]> {
    return this.runner.transaction(async (tx) => {
      const hostRow = first(
        await tx.query(
          `CYPHER 25
           MATCH (host:FlueSubmission {key: $key})
           SET host.revision = coalesce(host.revision, 0) + 1
           WITH host
           WHERE host.status = 'running' AND host.attemptId = $attemptId
           RETURN host.sessionKey AS sessionKey`,
          { key: this.submissionKey(host.submissionId), attemptId: host.attemptId },
        ),
      );
      if (!hostRow) return [];

      const rows = await tx.query(
        `CYPHER 25
         MATCH (s:FlueSubmission {
           namespace: $namespace,
           sessionKey: $sessionKey,
           status: 'queued'
         })
         RETURN ${submissionProjection()}
         ORDER BY s.sequence ASC`,
        {
          namespace: this.namespace,
          sessionKey: stringValue(hostRow.sessionKey, 'session key'),
        },
      );

      const claimed: AgentSubmission[] = [];
      for (const row of rows) {
        if (row.canonicalReadyAt === null || row.abortRequestedAt !== null) break;

        let submission: AgentSubmission;
        try {
          const submissionId = stringValue(row.submissionId, 'submission id');
          submission = this.parseSubmission(row, await this.readChunks(tx, submissionId));
        } catch {
          break;
        }
        if (submission.input.agent !== agentName) break;

        const updated = await tx.query(
          `CYPHER 25
           MATCH (s:FlueSubmission {key: $key})
           MATCH (host:FlueSubmission {key: $hostKey})
           SET s.revision = coalesce(s.revision, 0) + 1
           WITH s, host
           WHERE s.status = 'queued'
           SET s.status = 'joining'
           MERGE (s)-[:JOINS]->(host)
           RETURN s.submissionId AS submissionId`,
          {
            key: this.submissionKey(submission.submissionId),
            hostKey: this.submissionKey(host.submissionId),
          },
        );
        if (updated.length === 0) break;
        claimed.push({
          ...submission,
          status: 'joining',
          joinedInto: host.submissionId,
        });
      }
      return claimed;
    });
  }

  async finalizeJoinedSubmission(
    host: SubmissionAttemptRef,
    submissionId: string,
  ): Promise<boolean> {
    return this.runner.transaction(async (tx) => {
      const rows = await tx.query(
        `CYPHER 25
         MATCH (host:FlueSubmission {key: $hostKey})
         SET host.revision = coalesce(host.revision, 0) + 1
         WITH host
         WHERE host.status = 'running' AND host.attemptId = $attemptId
         MATCH (s:FlueSubmission {key: $submissionKey})-[:JOINS]->(host)
         SET s.revision = coalesce(s.revision, 0) + 1
         WITH s
         WHERE s.status = 'joining'
         SET s.status = 'joined', s.inputAppliedAt = coalesce(s.inputAppliedAt, toInteger($now))
         RETURN s.submissionId AS submissionId`,
        {
          hostKey: this.submissionKey(host.submissionId),
          submissionKey: this.submissionKey(submissionId),
          attemptId: host.attemptId,
          now: Date.now(),
        },
      );
      return rows.length > 0;
    });
  }

  async revertJoiningSubmission(
    host: SubmissionAttemptRef,
    submissionId: string,
  ): Promise<boolean> {
    return this.runner.transaction(async (tx) => {
      const rows = await tx.query(
        `CYPHER 25
         MATCH (host:FlueSubmission {key: $hostKey})
         SET host.revision = coalesce(host.revision, 0) + 1
         WITH host
         WHERE host.status = 'running' AND host.attemptId = $attemptId
         MATCH (s:FlueSubmission {key: $submissionKey})-[join:JOINS]->(host)
         SET s.revision = coalesce(s.revision, 0) + 1
         WITH s, join
         WHERE s.status = 'joining'
         SET s.status = 'queued', s.inputAppliedAt = null
         DELETE join
         RETURN s.submissionId AS submissionId`,
        {
          hostKey: this.submissionKey(host.submissionId),
          submissionKey: this.submissionKey(submissionId),
          attemptId: host.attemptId,
        },
      );
      return rows.length > 0;
    });
  }

  async listJoinedSubmissions(hostSubmissionId: string): Promise<AgentSubmission[]> {
    return this.runner.transaction(async (tx) => {
      const rows = await tx.query(
        `CYPHER 25
         MATCH (s:FlueSubmission)-[:JOINS]->(
           :FlueSubmission {key: $hostKey}
         )
         WHERE s.status IN ['joining', 'joined']
         RETURN ${submissionProjection()}
         ORDER BY s.sequence ASC`,
        { hostKey: this.submissionKey(hostSubmissionId) },
      );
      return this.parseOperationalRows(rows, 'active', tx);
    });
  }

  async renewLeases(ownerId: string, submissionIds: string[]): Promise<void> {
    if (submissionIds.length === 0) return;
    await this.runner.query(
      `CYPHER 25
       UNWIND $keys AS key
       MATCH (s:FlueSubmission {key: key})
       WHERE s.status = 'running' AND s.ownerId = $ownerId
       SET s.leaseExpiresAt = toInteger($leaseExpiresAt),
           s.revision = coalesce(s.revision, 0) + 1`,
      {
        keys: submissionIds.map((submissionId) => this.submissionKey(submissionId)),
        ownerId,
        leaseExpiresAt: Date.now() + LEASE_DURATION_MS,
      },
    );
  }

  async listExpiredSubmissions(): Promise<AgentSubmission[]> {
    return this.runner.transaction(async (tx) => {
      const rows = await tx.query(
        `CYPHER 25
         MATCH (s:FlueSubmission {namespace: $namespace, status: 'running'})
         WHERE s.leaseExpiresAt > 0 AND s.leaseExpiresAt < toInteger($now)
         RETURN ${submissionProjection()}
         ORDER BY s.sequence ASC`,
        { namespace: this.namespace, now: Date.now() },
      );
      return this.parseOperationalRows(rows, 'active', tx);
    });
  }

  private async settleRunning(
    attempt: SubmissionAttemptRef,
    error: string | null,
  ): Promise<boolean> {
    return this.runner.transaction(async (tx) => {
      const rows = await tx.query(
        `CYPHER 25
         MATCH (s:FlueSubmission {key: $key})
         SET s.revision = coalesce(s.revision, 0) + 1
         WITH s
         WHERE s.status = 'running' AND s.attemptId = $attemptId
         SET s.status = 'settled', s.settledAt = toInteger($now), s.error = $error
         RETURN s.submissionId AS submissionId`,
        {
          key: this.submissionKey(attempt.submissionId),
          attemptId: attempt.attemptId,
          now: Date.now(),
          error,
        },
      );
      if (rows.length === 0) return false;
      await this.settleJoinedSubmissions(tx, attempt.submissionId, error);
      return true;
    });
  }

  private async settleJoinedSubmissions(
    tx: Neo4jTransaction,
    hostSubmissionId: string,
    error: string | null,
  ): Promise<void> {
    await tx.query(
      `CYPHER 25
       MATCH (s:FlueSubmission {status: 'joined'})-[:JOINS]->(
         :FlueSubmission {key: $hostKey}
       )
       SET s.status = 'settled',
           s.settledAt = toInteger($now),
           s.error = $error,
           s.revision = coalesce(s.revision, 0) + 1`,
      { hostKey: this.submissionKey(hostSubmissionId), now: Date.now(), error },
    );
    await tx.query(
      `CYPHER 25
       MATCH (s:FlueSubmission {status: 'joining'})-[join:JOINS]->(
         :FlueSubmission {key: $hostKey}
       )
       SET s.status = 'queued',
           s.inputAppliedAt = null,
           s.revision = coalesce(s.revision, 0) + 1
       DELETE join`,
      { hostKey: this.submissionKey(hostSubmissionId) },
    );
  }

  private async admit(input: AgentSubmissionInput): Promise<AgentDispatchAdmission> {
    return this.runner.transaction(async (tx) => {
      const token = randomUUID();
      return admitSubmissionWithBackend(input, {
        insertIfAbsent: async (row) => {
          await tx.query(
            `CYPHER 25
             MERGE (s:FlueSubmission {key: $key})
               ON CREATE SET s.namespace = $namespace,
                             s.submissionId = $submissionId,
                             s.sessionKey = $sessionKey,
                             s.kind = $kind,
                             s.payload = $payload,
                             s.status = 'queued',
                             s.acceptedAt = toInteger($acceptedAt),
                             s.attemptCount = 0,
                             s.maxAttempts = toInteger($defaultMaxAttempts),
                             s.timeoutAt = 0,
                             s.leaseExpiresAt = 0,
                             s.revision = 0,
                             s.createdToken = $token
             WITH s, s.createdToken = $token AS created
             MERGE (counter:FlueCounter {key: $counterKey})
               ON CREATE SET counter.namespace = $namespace,
                             counter.name = 'submission',
                             counter.value = 0
             WITH s, counter, created, counter.value + 1 AS nextSequence
             FOREACH (_ IN CASE WHEN created THEN [1] ELSE [] END |
               SET s.sequence = nextSequence,
                   counter.value = nextSequence,
                   s.createdToken = null
             )
             WITH s
             OPTIONAL MATCH (stream:FlueConversationStream {key: $streamKey})
             FOREACH (_ IN CASE WHEN stream IS NULL THEN [] ELSE [1] END |
               MERGE (s)-[:FOR_STREAM]->(stream)
             )
             RETURN s.submissionId AS submissionId`,
            {
              key: this.submissionKey(row.submissionId),
              counterKey: storageKey(this.namespace, 'counter', 'submission'),
              namespace: this.namespace,
              token,
              submissionId: row.submissionId,
              sessionKey: row.sessionKey,
              streamKey: this.streamKeyForSession(row.sessionKey),
              kind: row.kind,
              payload: row.payload,
              acceptedAt: row.acceptedAt,
              defaultMaxAttempts: DURABILITY_DEFAULT_MAX_ATTEMPTS,
            },
          );
        },
        getExisting: async (submissionId) =>
          first(
            await tx.query(
              `CYPHER 25
               MATCH (s:FlueSubmission {key: $key})
               RETURN ${submissionProjection()}`,
              { key: this.submissionKey(submissionId) },
            ),
          ),
        readChunks: (submissionId) => this.readChunks(tx, submissionId),
        replaceChunks: (submissionId, chunks) => this.replaceChunks(tx, submissionId, chunks),
        parseSubmission: (row, chunks) => this.parseSubmission(row, chunks),
      });
    });
  }

  private async readChunks(
    runner: Pick<Neo4jRunner, 'query'> | Neo4jTransaction,
    submissionId: string,
  ): Promise<SubmissionChunkRow[]> {
    const rows = await runner.query(
      `CYPHER 25
       MATCH (:FlueSubmission {key: $submissionKey})-[:HAS_CHUNK]->(
         c:FlueSubmissionChunk
       )
       RETURN c.itemId AS itemId,
              c.index AS chunkIndex,
              c.count AS chunkCount,
              c.data AS data
       ORDER BY c.itemId ASC, c.index ASC`,
      { submissionKey: this.submissionKey(submissionId) },
    );
    return rows.map((row) => ({
      itemId: stringValue(row.itemId, 'submission chunk item id'),
      index: integer(row.chunkIndex, 'submission chunk index'),
      count: integer(row.chunkCount, 'submission chunk count'),
      data: stringValue(row.data, 'submission chunk data'),
    }));
  }

  private async replaceChunks(
    tx: Neo4jTransaction,
    submissionId: string,
    chunks: readonly SubmissionChunkRow[],
  ): Promise<void> {
    await tx.query(
      `CYPHER 25
       MATCH (:FlueSubmission {key: $submissionKey})-[hasChunk:HAS_CHUNK]->(
         c:FlueSubmissionChunk
       )
       DELETE hasChunk, c`,
      { submissionKey: this.submissionKey(submissionId) },
    );
    if (chunks.length === 0) return;
    await tx.query(
      `CYPHER 25
       MATCH (submission:FlueSubmission {key: $submissionKey})
       UNWIND $chunks AS chunk
       CREATE (c:FlueSubmissionChunk {key: chunk.key})
       SET c.namespace = $namespace,
           c.itemId = chunk.itemId,
           c.index = toInteger(chunk.index),
           c.count = toInteger(chunk.count),
           c.data = chunk.data
       CREATE (submission)-[:HAS_CHUNK]->(c)`,
      {
        submissionKey: this.submissionKey(submissionId),
        namespace: this.namespace,
        chunks: chunks.map((chunk) => ({
          key: storageKey(this.namespace, 'submission_chunk', submissionId, chunk.itemId, chunk.index),
          itemId: chunk.itemId,
          index: chunk.index,
          count: chunk.count,
          data: chunk.data,
        })),
      },
    );
  }

  private async parseOperationalRows(
    rows: Neo4jRow[],
    status: 'queued' | 'active',
    tx: Neo4jTransaction,
  ): Promise<AgentSubmission[]> {
    const submissions: AgentSubmission[] = [];
    for (const row of rows) {
      try {
        const submissionId = stringValue(row.submissionId, 'submission id');
        submissions.push(
          this.parseSubmission(row, await this.readChunks(tx, submissionId)),
        );
      } catch (error) {
        const sequence = integer(row.sequence, 'submission sequence');
        console.error('[flue] Terminating malformed submission (sequence %d):', sequence, error);
        await this.failSubmissionSequence(sequence, status, error, tx);
      }
    }
    return submissions;
  }

  private async failSubmissionSequence(
    sequence: number,
    status: 'queued' | 'active',
    error: unknown,
    tx: Neo4jTransaction,
  ): Promise<void> {
    const row = first(
      await tx.query(
        `CYPHER 25
         MATCH (s:FlueSubmission {namespace: $namespace})
         WHERE s.sequence = toInteger($sequence)
         SET s.revision = coalesce(s.revision, 0) + 1
         WITH s
         WHERE ${status === 'queued' ? "s.status = 'queued'" : "s.status = 'running'"}
         SET s.status = 'settled', s.settledAt = toInteger($now), s.error = $error
         RETURN s.submissionId AS submissionId`,
        {
          namespace: this.namespace,
          sequence,
          now: Date.now(),
          error: error instanceof Error ? error.message : String(error),
        },
      ),
    );
    if (row) {
      await this.settleJoinedSubmissions(
        tx,
        stringValue(row.submissionId, 'submission id'),
        error instanceof Error ? error.message : String(error),
      );
    }
  }

  private parseSubmission(row: Neo4jRow, chunks: readonly SubmissionChunkRow[]): AgentSubmission {
    const sequence = integer(row.sequence, 'submission sequence');
    const submissionId = stringValue(row.submissionId, 'submission id');
    const sessionKey = stringValue(row.sessionKey, 'session key');
    const kind = row.kind;
    const status = row.status;
    const acceptedAt = integer(row.acceptedAt, 'submission acceptedAt');
    const canonicalReadyAt = optionalInteger(row.canonicalReadyAt, 'canonical ready timestamp');
    const attemptId = optionalString(row.attemptId, 'attempt id');
    const inputAppliedAt = optionalInteger(row.inputAppliedAt, 'input applied timestamp');
    const abortRequestedAt = optionalInteger(row.abortRequestedAt, 'abort requested timestamp');
    const startedAt = optionalInteger(row.startedAt, 'started timestamp');
    const joinedInto = optionalString(row.joinedInto, 'joined host id');
    const error = optionalString(row.error, 'submission error');
    const settledAt = optionalInteger(row.settledAt, 'settled timestamp');
    const attemptCount = integer(row.attemptCount, 'attempt count');
    const maxAttempts = integer(row.maxAttempts, 'maximum attempts');
    const timeoutAt = integer(row.timeoutAt, 'timeout timestamp');
    const ownerId = optionalString(row.ownerId, 'owner id');
    const leaseExpiresAt = integer(row.leaseExpiresAt, 'lease expiry timestamp');

    if (
      (kind !== 'dispatch' && kind !== 'direct') ||
      (status !== 'queued' &&
        status !== 'running' &&
        status !== 'terminalizing' &&
        status !== 'settled' &&
        status !== 'joining' &&
        status !== 'joined') ||
      (status === 'queued' &&
        (attemptId !== undefined ||
          inputAppliedAt !== undefined ||
          startedAt !== undefined ||
          joinedInto !== undefined)) ||
      ((status === 'joining' || status === 'joined') && joinedInto === undefined) ||
      ((status === 'running' || status === 'terminalizing') &&
        (attemptId === undefined || startedAt === undefined))
    ) {
      throw new Error('[flue] Persisted Neo4j agent submission is malformed.');
    }

    const payload = JSON.parse(stringValue(row.payload, 'submission payload')) as unknown;
    const input = hydratePersistedSubmissionAttachments(payload as AgentSubmissionInput, chunks);
    if (
      !isSubmissionPayload(input, {
        kind,
        submissionId,
        sessionKey,
        acceptedAt,
      })
    ) {
      throw new Error('[flue] Persisted Neo4j agent submission payload is malformed.');
    }

    return {
      sequence,
      submissionId,
      sessionKey,
      kind,
      input,
      status,
      acceptedAt,
      canonicalReadyAt: canonicalReadyAt ?? null,
      ...(attemptId === undefined ? {} : { attemptId }),
      ...(inputAppliedAt === undefined ? {} : { inputAppliedAt }),
      ...(abortRequestedAt === undefined ? {} : { abortRequestedAt }),
      ...(startedAt === undefined ? {} : { startedAt }),
      ...(joinedInto === undefined ? {} : { joinedInto }),
      ...(error === undefined ? {} : { error }),
      ...(settledAt === undefined ? {} : { settledAt }),
      attemptCount,
      maxAttempts,
      timeoutAt,
      ...(ownerId === undefined ? {} : { ownerId }),
      leaseExpiresAt,
    };
  }

  private submissionKey(submissionId: string): string {
    return storageKey(this.namespace, 'submission', submissionId);
  }

  private streamKeyForSession(sessionKey: string): string | null {
    const identity = parseSessionStorageKey(sessionKey);
    if (!identity) return null;
    return storageKey(
      this.namespace,
      'stream',
      `agents/${identity.agentName}/${identity.instanceId}`,
    );
  }
}

function parseSettlementObligation(row: Neo4jRow): SubmissionSettlementObligation {
  return {
    submissionId: stringValue(row.submissionId, 'settlement submission id'),
    sessionKey: stringValue(row.sessionKey, 'settlement session key'),
    attemptId: stringValue(row.attemptId, 'settlement attempt id'),
    recordId: stringValue(row.recordId, 'settlement record id'),
    record: JSON.parse(stringValue(row.record, 'settlement record')) as SubmissionSettlementObligation['record'],
  };
}
