import { createHash, randomUUID } from 'node:crypto';
import {
  ChangeMessageVisibilityCommand, DeleteMessageCommand, GetQueueAttributesCommand, ReceiveMessageCommand,
  SendMessageCommand, type Message,
} from '@aws-sdk/client-sqs';
import { command, record, text } from './contracts';
import { atomic, database, postgresCode } from './database';
import { InputError, OutboxMessage, backoffSeconds, type Command } from './domain';
import type { Context } from './events';
import { Conflict, NotFound, Processor } from './processor';
import { maxReceive, queueNames, queueUrl, sqs, timeout } from './queues';
import { rows } from './store';
import { dlq, dlqDepth, lag, log, retries } from './telemetry';

const sleep = (ms: number) => new Promise<void>(resolve => setTimeout(resolve, ms));
type OutboxRow = { event_id: string; aggregate_id: string; payload: Record<string, unknown>; attempts: number; next_attempt_at: Date };

export async function publishOne(eventsUrl: string) {
  // A crash rolls back the claim; unpublished rows remain eligible with the same eventId.
  // If SQS accepted before the crash, downstream consumers must deduplicate that eventId.
  const published = await atomic(async db => {
    const [row] = await rows<OutboxRow>(db, `SELECT event_id,aggregate_id,payload,attempts,next_attempt_at FROM outbox
      WHERE published_at IS NULL AND next_attempt_at <= now()
      ORDER BY next_attempt_at,event_id LIMIT 1 FOR UPDATE SKIP LOCKED`);
    if (!row) return undefined;
    const message = OutboxMessage.rehydrate(row.event_id, row.payload, row.attempts, row.next_attempt_at, null);
    try {
      await sqs.send(new SendMessageCommand({
        QueueUrl: eventsUrl, MessageBody: JSON.stringify(message.payload), MessageDeduplicationId: message.eventId,
        MessageGroupId: row.aggregate_id,
      }), timeout());
    } catch {
      message.scheduleRetry(new Date());
      await db.query('UPDATE outbox SET attempts=$2,next_attempt_at=$3 WHERE event_id=$1', [message.eventId, message.attempts, message.nextAttemptAt]);
      return 'retry';
    }
    message.markPublished(new Date());
    await db.query('UPDATE outbox SET published_at=$2 WHERE event_id=$1', [message.eventId, message.publishedAt]);
    return 'published';
  });
  if (published === 'retry') retries.inc({ source: 'outbox' });
  return published !== undefined;
}

function parseMessage(raw: string): { input: Command; context: Context } {
  let envelope: ReturnType<typeof record>;
  try { envelope = record(JSON.parse(raw)); }
  catch { throw new InputError('Envelope inválido'); }
  if (envelope.type !== 'WagerTransactionRequested') throw new InputError('Tipo de mensagem inválido');
  const occurredAt = text(envelope.occurredAt, 'occurredAt');
  if (!/^\d{4}-\d{2}-\d{2}T/.test(occurredAt) || !Number.isFinite(Date.parse(occurredAt))) throw new InputError('Data inválida');
  const messageId = text(envelope.messageId, 'messageId');
  const data = record(envelope.data);
  return {
    input: command(data, data.idempotencyKey),
    context: { messageId, correlationId: envelope.correlationId === undefined ? messageId : text(envelope.correlationId, 'correlationId'), causationId: messageId },
  };
}

export async function consume(
  message: Message, inputUrl: string, deadUrl: string, processor: Processor,
  afterCommit?: () => Promise<void> | void,
) {
  const handle = message.ReceiptHandle;
  if (!handle || !message.Body) return;
  let parsed: ReturnType<typeof parseMessage> | undefined;
  let committed = false;
  const count = Number(message.Attributes?.ApproximateReceiveCount ?? '1');
  try {
    parsed = parseMessage(message.Body);
    await processor.submit(parsed.input, parsed.context);
    committed = true;
  } catch (error) {
    const permanent = error instanceof InputError || error instanceof Conflict || error instanceof NotFound;
    if (!permanent && count < maxReceive) {
      await sqs.send(new ChangeMessageVisibilityCommand({
        QueueUrl: inputUrl, ReceiptHandle: handle, VisibilityTimeout: backoffSeconds(count),
      }), timeout());
      retries.inc({ source: 'sqs' });
      log('warn', 'message_retry', parsed?.context, { walletId: parsed?.input.walletId, providerId: parsed?.input.providerId, code: postgresCode(error) });
      return;
    }
    let recovered = false;
    if (!permanent && parsed) {
      try {
        const { result } = await processor.submit(parsed.input, parsed.context, true);
        recovered = result.status !== 'FAILED';
      } catch { /* The original message is still retained in the DLQ if audit persistence is unavailable. */ }
    }
    if (recovered) {
      await sqs.send(new DeleteMessageCommand({ QueueUrl: inputUrl, ReceiptHandle: handle }), timeout());
      return;
    }
    const reason = error instanceof Conflict ? error.code : error instanceof InputError ? 'INVALID_MESSAGE'
      : error instanceof NotFound ? 'WALLET_NOT_FOUND' : 'RECEIVE_ATTEMPTS_EXHAUSTED';
    const context = parsed?.context ?? { correlationId: message.MessageId ?? randomUUID(), messageId: message.MessageId };
    const deadId = createHash('sha256').update(message.MessageId ?? handle).digest('hex');
    await sqs.send(new SendMessageCommand({
      QueueUrl: deadUrl, MessageBody: message.Body, MessageGroupId: parsed?.input.walletId ?? 'invalid',
      MessageDeduplicationId: deadId, MessageAttributes: { failureCode: { DataType: 'String', StringValue: reason } },
    }), timeout());
    dlq.inc();
    log('warn', 'message_dead_letter', context, { walletId: parsed?.input.walletId, providerId: parsed?.input.providerId, code: reason });
  }
  // Ack only after the SQL commit: a crash here redelivers into persistent idempotency.
  if (committed) await afterCommit?.();
  await sqs.send(new DeleteMessageCommand({ QueueUrl: inputUrl, ReceiptHandle: handle }), timeout());
}

export class Workers {
  private stopping = false;
  private tasks: Promise<void>[] = [];
  constructor(private readonly processor: Processor) {}

  start() {
    this.tasks = [
      this.loop('reference', async () => { await this.processor.pendingTick(() => this.stopping); return false; }, 500),
      this.loop('outbox', async () => publishOne(await queueUrl(queueNames.events)), 300),
      this.loop('sqs', () => this.pollSqs(), 150),
      this.loop('metrics', async () => { await this.measure(); return false; }, 5000),
    ];
  }

  async stop() {
    this.stopping = true;
    await Promise.allSettled(this.tasks);
  }

  private async loop(name: string, run: () => Promise<boolean>, idleMs: number) {
    while (!this.stopping) {
      try { if (!await run() && !this.stopping) await sleep(idleMs); }
      catch {
        log('warn', name + '_worker_error');
        if (!this.stopping) await sleep(1000);
      }
    }
  }

  private async pollSqs() {
    const input = await queueUrl(queueNames.input);
    const dead = await queueUrl(queueNames.dead);
    if (this.stopping) return false;
    const result = await sqs.send(new ReceiveMessageCommand({
      QueueUrl: input, MaxNumberOfMessages: 1, WaitTimeSeconds: 3,
      MessageSystemAttributeNames: ['ApproximateReceiveCount'],
    }), timeout());
    const [message] = result.Messages ?? [];
    if (!message) return false;
    if (this.stopping && message.ReceiptHandle) {
      await sqs.send(new ChangeMessageVisibilityCommand({
        QueueUrl: input, ReceiptHandle: message.ReceiptHandle, VisibilityTimeout: 0,
      }), timeout());
      return false;
    }
    await consume(message, input, dead, this.processor);
    return true;
  }

  private async measure() {
    const [[age], attributes] = await Promise.all([
      rows<{ lag: string }>(database, "SELECT COALESCE(EXTRACT(EPOCH FROM (now()-min(occurred_at))),0) AS lag FROM outbox WHERE published_at IS NULL"),
      queueUrl(queueNames.dead).then(url => sqs.send(new GetQueueAttributesCommand({
        QueueUrl: url, AttributeNames: ['ApproximateNumberOfMessages'],
      }), timeout())),
    ]);
    lag.set(Math.max(0, Number(age.lag)));
    dlqDepth.set(Number(attributes.Attributes?.ApproximateNumberOfMessages ?? '0'));
  }
}
