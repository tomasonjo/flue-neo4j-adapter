import type { PersistenceAdapter } from '@flue/runtime/adapter';
import { Neo4jAttachmentStore } from './attachment-store.js';
import { Neo4jConversationStreamStore } from './conversation-store.js';
import { validateNamespace } from './internal.js';
import type { Neo4jAdapterOptions, Neo4jRunner } from './runner.js';
import { ensureSchema } from './schema.js';
import { Neo4jSubmissionStore } from './submission-store.js';

export type {
  Neo4jAdapterOptions,
  Neo4jParameter,
  Neo4jParameters,
  Neo4jQuery,
  Neo4jRow,
  Neo4jRunner,
  Neo4jTransaction,
} from './runner.js';

/**
 * Create a Neo4j-backed Flue persistence adapter from a configured runner.
 *
 * The runner keeps the database driver outside this package, matching Flue's
 * bring-your-own-driver ecosystem adapters. Its transaction callback must use
 * one retryable Neo4j write transaction.
 */
export function neo4j(
  runner: Neo4jRunner,
  options: Neo4jAdapterOptions = {},
): PersistenceAdapter {
  const namespace = validateNamespace(options.namespace);
  let migrated = false;
  let closed = false;

  return {
    async migrate() {
      migrated = false;
      await ensureSchema(runner, namespace);
      migrated = true;
    },
    connect() {
      if (!migrated) {
        throw new TypeError(
          'flue-neo4j-adapter connect() requires a successful migrate() first.',
        );
      }
      const submissionStore = new Neo4jSubmissionStore(runner, namespace);
      return {
        submissionStore,
        conversationStreamStore: new Neo4jConversationStreamStore(runner, namespace),
        attachmentStore: new Neo4jAttachmentStore(runner, namespace),
      };
    },
    async close() {
      if (closed) return;
      closed = true;
      await runner.close();
    },
  };
}
