import {
  AttachmentConflictError,
  attachmentBytesEqual,
  copyAttachmentBytes,
  sameAttachmentRef,
  verifyAttachmentBytes,
} from '@flue/runtime/adapter';
import type {
  AttachmentStore,
  GetAttachmentInput,
  PutAttachmentInput,
  StoredAttachment,
} from '@flue/runtime/adapter';
import {
  binaryValue,
  first,
  integer,
  neo4jBytes,
  storageKey,
  stringValue,
} from './internal.js';
import type { Neo4jRunner } from './runner.js';

export class Neo4jAttachmentStore implements AttachmentStore {
  constructor(
    private readonly runner: Neo4jRunner,
    private readonly namespace: string,
  ) {}

  async put(input: PutAttachmentInput): Promise<void> {
    await verifyAttachmentBytes(input.attachment, input.bytes);
    const row = first(
      await this.runner.query(
        `CYPHER 25
         MERGE (a:FlueAttachment {key: $key})
           ON CREATE SET a.namespace = $namespace,
                         a.streamPath = $streamPath,
                         a.attachmentId = $attachmentId,
                         a.mimeType = $mimeType,
                         a.byteSize = toInteger($byteSize),
                         a.digest = $digest,
                         a.conversationId = $conversationId,
                         a.bytes = $bytes,
                         a.createdAt = toInteger($createdAt)
         WITH a
         OPTIONAL MATCH (stream:FlueConversationStream {key: $streamKey})
         FOREACH (_ IN CASE WHEN stream IS NULL THEN [] ELSE [1] END |
           MERGE (stream)-[:HAS_ATTACHMENT]->(a)
         )
         RETURN a.mimeType AS mimeType,
                a.byteSize AS byteSize,
                a.digest AS digest,
                a.conversationId AS conversationId,
                a.bytes AS bytes`,
        {
          key: this.attachmentKey(input.streamPath, input.attachment.id),
          streamKey: this.streamKey(input.streamPath),
          namespace: this.namespace,
          streamPath: input.streamPath,
          attachmentId: input.attachment.id,
          mimeType: input.attachment.mimeType,
          byteSize: input.attachment.size,
          digest: input.attachment.digest,
          conversationId: input.conversationId,
          bytes: neo4jBytes(input.bytes),
          createdAt: Date.now(),
        },
      ),
    );
    const persisted = row ? parseAttachment(row, input.attachment.id) : null;
    if (
      !persisted ||
      !sameAttachmentRef(persisted.attachment, input.attachment) ||
      persisted.conversationId !== input.conversationId ||
      !attachmentBytesEqual(persisted.bytes, input.bytes)
    ) {
      throw new AttachmentConflictError({
        path: input.streamPath,
        attachmentId: input.attachment.id,
      });
    }
  }

  async get(input: GetAttachmentInput): Promise<StoredAttachment | null> {
    const row = first(
      await this.runner.query(
        `CYPHER 25
         MATCH (a:FlueAttachment {key: $key})
         WHERE a.conversationId = $conversationId
         RETURN a.mimeType AS mimeType,
                a.byteSize AS byteSize,
                a.digest AS digest,
                a.conversationId AS conversationId,
                a.bytes AS bytes`,
        {
          key: this.attachmentKey(input.streamPath, input.attachmentId),
          conversationId: input.conversationId,
        },
      ),
    );
    if (!row) return null;
    const persisted = parseAttachment(row, input.attachmentId);
    await verifyAttachmentBytes(persisted.attachment, persisted.bytes);
    return {
      attachment: { ...persisted.attachment },
      bytes: copyAttachmentBytes(persisted.bytes),
    };
  }

  private attachmentKey(streamPath: string, attachmentId: string): string {
    return storageKey(this.namespace, 'attachment', streamPath, attachmentId);
  }

  private streamKey(streamPath: string): string {
    return storageKey(this.namespace, 'stream', streamPath);
  }
}

function parseAttachment(row: Record<string, unknown>, attachmentId: string) {
  return {
    attachment: {
      id: attachmentId,
      mimeType: stringValue(row.mimeType, 'attachment MIME type'),
      size: integer(row.byteSize, 'attachment byte size'),
      digest: stringValue(row.digest, 'attachment digest'),
    },
    bytes: binaryValue(row.bytes, 'attachment bytes'),
    conversationId: stringValue(row.conversationId, 'attachment conversation id'),
  };
}
