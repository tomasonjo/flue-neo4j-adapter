import { randomUUID } from 'node:crypto';
import {
  defineAttachmentStoreContractTests,
  defineConversationStreamStoreContractTests,
  defineStoreContractTests,
} from '@flue/runtime/test-utils';
import neo4jDriver from 'neo4j-driver';
import { afterAll, describe, it } from 'vitest';
import { neo4j } from '../src/index.js';
import type { Neo4jRunner } from '../src/index.js';
import { createDriverRunner } from './neo4j-runner.js';

const uri = process.env.FLUE_NEO4J_TEST_URI;

if (!uri) {
  describe.skip('Neo4j Flue contract tests', () => {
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

  function contractBackend() {
    let currentNamespace: string | undefined;
    return {
      async stores() {
        currentNamespace = `contract_${randomUUID()}`;
        const adapter = neo4j(runner, { namespace: currentNamespace });
        await adapter.migrate?.();
        return adapter.connect();
      },
      async cleanup() {
        if (currentNamespace) await deleteNamespace(runner, currentNamespace);
        currentNamespace = undefined;
      },
    };
  }

  const submissions = contractBackend();
  defineStoreContractTests('Neo4j AgentSubmissionStore', {
    create: async () => (await submissions.stores()).submissionStore,
    cleanup: () => submissions.cleanup(),
    formatVersion: {
      async open() {
        const namespace = `format_${randomUUID()}`;
        const adapter = neo4j(runner, { namespace });
        return {
          migrate: async () => {
            await adapter.migrate?.();
          },
          async readStamp(name: string) {
            const rows = await runner.query(
              `CYPHER 25
               MATCH (m:FlueMeta {key: $key})
               RETURN m.value AS value`,
              { key: JSON.stringify([namespace, name]) },
            );
            const value = rows[0]?.value;
            return value === null || value === undefined ? undefined : String(value);
          },
          async writeStamp(name: string, value: string) {
            await runner.query(
              `CYPHER 25
               MERGE (m:FlueMeta {key: $key})
               SET m.namespace = $namespace, m.name = $name, m.value = $value`,
              { key: JSON.stringify([namespace, name]), namespace, name, value },
            );
          },
          async deleteStamp(name: string) {
            await runner.query(
              `CYPHER 25
               MATCH (m:FlueMeta {key: $key})
               DELETE m`,
              { key: JSON.stringify([namespace, name]) },
            );
          },
          cleanup: () => deleteNamespace(runner, namespace),
        };
      },
    },
  });

  const conversations = contractBackend();
  defineConversationStreamStoreContractTests('Neo4j ConversationStreamStore', {
    create: async () => {
      const stores = await conversations.stores();
      return {
        stream: stores.conversationStreamStore,
        submissionStore: stores.submissionStore,
      };
    },
    cleanup: () => conversations.cleanup(),
  });

  const attachments = contractBackend();
  defineAttachmentStoreContractTests('Neo4j AttachmentStore', {
    create: async () => (await attachments.stores()).attachmentStore,
    cleanup: () => attachments.cleanup(),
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
