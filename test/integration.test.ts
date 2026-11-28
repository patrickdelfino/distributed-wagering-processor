import 'reflect-metadata';
import { afterAll, beforeAll, expect, test } from 'bun:test';
import { randomUUID } from 'node:crypto';
import {
  ChangeMessageVisibilityCommand, DeleteMessageCommand, ReceiveMessageCommand, SendMessageCommand, type Message,
} from '@aws-sdk/client-sqs';
import { command } from '../src/contracts';
import { database } from '../src/database';
import { Processor } from '../src/processor';
import { provisionQueues, queueNames, queueUrl, sqs, timeout } from '../src/queues';
import { consume, publishOne } from '../src/workers';

const processIds = new Set<ReturnType<typeof spawn>>();
const apiProcesses: ReturnType<typeof spawn>[] = [];
const processor = new Processor();
const bases = [3101, 3102, 3103, 3104].map(port => 'http://127.0.0.1:' + port);
const ctx = () => ({ correlationId: randomUUID() });
const sleep = (ms: number) => new Promise(resolve => setTimeout(resolve, ms));
type OpenWallet = { id: string; playerId: string; balance: { amount: string; currency: string }; version: number };
type TxResponse = { status: string; transactionId: string; balance: OpenWallet['balance']; idempotentReplay: boolean; failureCode?: string; code?: string };
let input: string;
let dead: string;
let events: string;
const wallets = new Set<string>();

function spawn(args: string[], env: Record<string, string> = {}) {
  return Bun.spawn([process.execPath, ...args], { env: { ...process.env, ...env }, stdout: 'pipe', stderr: 'pipe' });
}
async function start(index: number, workers = 'off') {
  const child = spawn(['src/main.ts'], { PORT: String(3101 + index), WORKERS: workers });
  processIds.add(child);
  apiProcesses[index] = child;
  for (let attempt = 0; attempt < 100; attempt++) {
    try { if ((await fetch(bases[index] + '/health/live')).ok) return child; } catch {}
    if (child.exitCode !== null) throw new Error(await new Response(child.stderr).text());
    await sleep(50);
  }
  throw new Error('Timeout iniciando API');
}
async function request<T>(path: string, body?: unknown, key?: string, index = 0) {
  const response = await fetch(bases[index] + path, {
    method: body === undefined ? 'GET' : 'POST',
    headers: { 'content-type': 'application/json', ...(key ? { 'Idempotency-Key': key } : {}) },
    body: body === undefined ? undefined : JSON.stringify(body),
  });
  return { http: response.status, body: await response.json() as T };
}
async function open(amount = '100.00') {
  const result = await request<OpenWallet>('/wallets', { playerId: randomUUID(), initialBalance: { amount, currency: 'BRL' } });
  expect(result.http).toBe(201);
  wallets.add(result.body.id);
  return result.body;
}
function wager(wallet: OpenWallet, kind = 'BET', amount = '80.00', ref?: string) {
  return {
    externalTransactionId: randomUUID(), providerId: 'provider-a', playerId: wallet.playerId, walletId: wallet.id,
    roundId: 'round', gameId: 'game', kind, money: { amount, currency: 'BRL' }, referenceExternalTransactionId: ref,
  };
}
type Wager = ReturnType<typeof wager>;
const keyFor = (data: Wager) => data.providerId + ':' + data.externalTransactionId;
async function post(data: Wager, index = 0, key = keyFor(data)) {
  return request<TxResponse>('/wagering/transactions', data, key, index);
}
async function send(data: Wager | string, id = randomUUID()) {
  const body = typeof data === 'string' ? data : JSON.stringify({
    messageId: id, occurredAt: new Date().toISOString(), type: 'WagerTransactionRequested',
    data: { ...data, idempotencyKey: keyFor(data) },
  });
  await sqs.send(new SendMessageCommand({
    QueueUrl: input, MessageGroupId: typeof data === 'string' ? 'invalid' : data.walletId,
    MessageDeduplicationId: randomUUID(), MessageBody: body,
  }), timeout());
  return id;
}
async function receive(url: string, wait = 2): Promise<Message | undefined> {
  return (await sqs.send(new ReceiveMessageCommand({
    QueueUrl: url, WaitTimeSeconds: wait, MaxNumberOfMessages: 1,
    MessageSystemAttributeNames: ['ApproximateReceiveCount'],
  }), timeout())).Messages?.[0];
}
async function remove(url: string, message: Message) {
  await sqs.send(new DeleteMessageCommand({ QueueUrl: url, ReceiptHandle: message.ReceiptHandle }), timeout());
}
async function reconcile(id: string) {
  const result = await request<{ consistent: boolean; storedBalance: { amount: string } }>('/wallets/' + id + '/reconciliation', {});
  expect(result.http).toBe(200);
  expect(result.body.consistent).toBe(true);
  return result.body.storedBalance.amount;
}

beforeAll(async () => {
  await database.initialize();
  await database.runMigrations();
  await provisionQueues();
  [input, dead, events] = await Promise.all([queueUrl(queueNames.input), queueUrl(queueNames.dead), queueUrl(queueNames.events)]);
  await Promise.all([0, 1, 2].map(index => start(index)));
}, 25_000);
afterAll(async () => {
  try {
    for (const id of wallets) await reconcile(id);
  } finally {
    await Promise.all([...processIds].map(async child => {
      if (child.exitCode === null && child.signalCode === null) child.kill('SIGTERM');
      await child.exited;
    }));
    await database.destroy();
    sqs.destroy();
  }
}, 30_000);

test('migrations são registradas e schema aplica unicidade, valor não negativo e ledger append-only', async () => {
  const wallet = await open();
  const ready = await request('/health/ready');
  expect(ready).toEqual({ http: 200, body: { postgres: true, sqs: true } });
  expect((await database.query('SELECT name FROM migrations')).some((row: { name: string }) => row.name === 'InitialSchema1760000000000')).toBe(true);
  const duplicate = await request('/wallets', { playerId: wallet.playerId, initialBalance: { amount: '1.00', currency: 'BRL' } });
  expect(duplicate.http).toBe(409);
  await expect(database.query('UPDATE wallets SET balance=-1 WHERE id=$1', [wallet.id])).rejects.toMatchObject({ code: '23514' });
  await expect(database.query("UPDATE wallets SET balance='NaN' WHERE id=$1", [wallet.id])).rejects.toMatchObject({ code: '23514' });
  await expect(database.query('DELETE FROM wallet_ledger WHERE wallet_id=$1', [wallet.id])).rejects.toMatchObject({ code: '23000' });
  await expect(database.query('UPDATE wallet_ledger SET amount=amount WHERE wallet_id=$1', [wallet.id])).rejects.toMatchObject({ code: '23000' });
  await expect(database.query('UPDATE wallets SET balance=99 WHERE id=$1', [wallet.id])).rejects.toMatchObject({ code: '23514' });
  expect(await reconcile(wallet.id)).toBe('100.00');
});

test('50 reenvios em três processos debitam uma vez e preservam o saldo do resultado original', async () => {
  const wallet = await open();
  const data = wager(wallet, 'BET', '25.00');
  const outcomes = await Promise.all(Array.from({ length: 50 }, (_, index) => post(data, index % 3)));
  expect(outcomes.every(outcome => outcome.http === 200 && outcome.body.balance.amount === '75.00')).toBe(true);
  expect(new Set(outcomes.map(outcome => outcome.body.transactionId)).size).toBe(1);
  expect(outcomes.filter(outcome => outcome.body.idempotentReplay === false).length).toBe(1);
  expect((await post(wager(wallet, 'WIN', '10.00'))).body.status).toBe('PROCESSED');
  expect((await post(data)).body.balance.amount).toBe('75.00');
  expect((await post({ ...data, gameId: 'diverged' })).body.code).toBe('IDEMPOTENCY_PAYLOAD_MISMATCH');
  expect((await post(data, 0, 'other:' + data.externalTransactionId)).body.code).toBe('EXTERNAL_TRANSACTION_ALREADY_EXISTS');
  const first = await request<{ items: unknown[]; nextCursor: string }>('/wallets/' + wallet.id + '/ledger?limit=1');
  expect(first.body.items.length).toBe(1);
  const second = await request<{ items: unknown[] }>('/wallets/' + wallet.id + '/ledger?limit=2&cursor=' + first.body.nextCursor);
  expect(second.body.items.length).toBe(2);
  expect(await reconcile(wallet.id)).toBe('85.00');
});

test('duas apostas de 80 disputam 100 sem perder atualização', async () => {
  const wallet = await open();
  const result = await Promise.all([post(wager(wallet), 0), post(wager(wallet), 1)]);
  expect(result.map(outcome => outcome.body.status).sort()).toEqual(['PROCESSED', 'REJECTED']);
  expect(result.find(outcome => outcome.http === 422)?.body.failureCode).toBe('INSUFFICIENT_FUNDS');
  const [debits] = await database.query("SELECT count(*)::int AS count FROM wallet_ledger WHERE wallet_id=$1 AND direction='DEBIT'", [wallet.id]);
  expect(debits.count).toBe(1);
  expect(await reconcile(wallet.id)).toBe('20.00');
});

test('bloquear uma carteira deixa as demais avançarem', async () => {
  const [a, b] = await Promise.all([open(), open()]);
  const lock = database.createQueryRunner();
  await lock.startTransaction();
  await lock.query('SELECT id FROM wallets WHERE id=$1 FOR UPDATE', [a.id]);
  const waiting = post(wager(a), 0);
  try {
    let blocked = false;
    for (let attempt = 0; attempt < 40; attempt++) {
      const [result] = await database.query(`SELECT EXISTS(
        SELECT 1 FROM pg_stat_activity WHERE wait_event_type='Lock' AND query LIKE 'SELECT * FROM wallets WHERE id=%FOR UPDATE'
      ) AS blocked`);
      if (result.blocked) { blocked = true; break; }
      await sleep(25);
    }
    expect(blocked).toBe(true);
    expect((await post(wager(b), 1)).body.status).toBe('PROCESSED');
  } finally {
    await lock.rollbackTransaction();
    await lock.release();
  }
  expect((await waiting).body.status).toBe('PROCESSED');
});

test('referência fora de ordem, dedup de reversões, LOSS e saldo insuficiente para rollback', async () => {
  const wallet = await open();
  const bet = wager(wallet, 'BET', '25.00');
  const refund = wager(wallet, 'REFUND', '25.00', bet.externalTransactionId);
  await send(refund);
  await consume((await receive(input))!, input, dead, processor);
  const pending = await request<TxResponse>('/providers/provider-a/wagering/transactions/' + refund.externalTransactionId);
  expect(pending.body.status).toBe('PENDING_REFERENCE');
  expect((await post(refund)).http).toBe(202);
  expect((await post(bet, 2)).http).toBe(200);
  await database.query("UPDATE wager_transactions SET reference_due_at=now() WHERE external_id=$1", [refund.externalTransactionId]);
  await Promise.all([processor.pendingTick(), processor.pendingTick()]);
  expect((await post(refund)).body.balance.amount).toBe('100.00');
  expect((await post(wager(wallet, 'REFUND', '25.00', bet.externalTransactionId))).body.failureCode).toBe('REFERENCE_ALREADY_REVERSED');
  expect((await post(wager(wallet, 'ROLLBACK', '25.00', bet.externalTransactionId))).body.failureCode).toBe('REFERENCE_ALREADY_REVERSED');
  const win = wager(wallet, 'WIN', '50.00', bet.externalTransactionId);
  expect((await post(win)).http).toBe(200);
  expect((await post(wager(wallet, 'BET', '150.00'))).http).toBe(200);
  expect((await post(wager(wallet, 'ROLLBACK', '50.00', win.externalTransactionId))).body.failureCode).toBe('REVERSAL_INSUFFICIENT_FUNDS');
  const before = await request<OpenWallet>('/wallets/' + wallet.id);
  expect((await post(wager(wallet, 'LOSS', '25.00'))).http).toBe(200);
  const after = await request<OpenWallet>('/wallets/' + wallet.id);
  expect(after.body.version).toBe(before.body.version);
  const missing = wager(wallet, 'ROLLBACK', '1.00', 'missing');
  expect((await post(missing)).http).toBe(202);
  await database.query("UPDATE wager_transactions SET reference_due_at=now(), reference_attempts=6 WHERE external_id=$1", [missing.externalTransactionId]);
  await processor.pendingTick();
  expect((await post(missing)).body.failureCode).toBe('REFERENCE_NOT_FOUND');
  expect(await reconcile(wallet.id)).toBe('0.00');
});

test('dois rollbacks da mesma referência revertem o crédito uma vez', async () => {
  const wallet = await open();
  const win = wager(wallet, 'WIN', '25.00');
  expect((await post(win)).http).toBe(200);
  const a = wager(wallet, 'ROLLBACK', '25.00', win.externalTransactionId);
  const b = wager(wallet, 'ROLLBACK', '25.00', win.externalTransactionId);
  const results = await Promise.all([post(a, 0), post(b, 1)]);
  expect(results.map(result => result.http).sort()).toEqual([200, 422]);
  expect(results.find(result => result.http === 422)?.body.failureCode).toBe('REFERENCE_ALREADY_REVERSED');
  expect(await reconcile(wallet.id)).toBe('100.00');
});

test('falha na outbox reverte inbox, saldo, transação e ledger; retry e DLQ preservam auditoria', async () => {
  const wallet = await open();
  const data = wager(wallet);
  const id = await send(data);
  const failFunction = 'wager_test_fail_outbox';
  await database.query(`CREATE FUNCTION ${failFunction}() RETURNS trigger LANGUAGE plpgsql AS $$
    BEGIN IF NEW.aggregate_id::text = '${wallet.id}' AND NEW.event_type='WalletBalanceChanged' THEN
      RAISE EXCEPTION 'injected failure' USING ERRCODE='40001'; END IF; RETURN NEW; END; $$;
    CREATE TRIGGER wager_test_fail_outbox BEFORE INSERT ON outbox FOR EACH ROW EXECUTE FUNCTION ${failFunction}();`);
  try {
    for (let attempt = 1; attempt <= 5; attempt++) {
      const message = await receive(input);
      expect(message?.Attributes?.ApproximateReceiveCount).toBe(String(attempt));
      await consume(message!, input, dead, processor);
      if (attempt === 1) {
        expect((await database.query('SELECT * FROM inbox WHERE message_id=$1', [id])).length).toBe(0);
        expect((await database.query('SELECT * FROM wager_transactions WHERE external_id=$1', [data.externalTransactionId])).length).toBe(0);
        expect((await database.query('SELECT * FROM wallet_ledger WHERE wallet_id=$1', [wallet.id])).length).toBe(1);
        expect((await database.query('SELECT * FROM outbox WHERE aggregate_id=$1', [wallet.id])).length).toBe(2);
        expect(await reconcile(wallet.id)).toBe('100.00');
        expect(await receive(input, 0)).toBeUndefined();
      }
      if (attempt < 5) await sqs.send(new ChangeMessageVisibilityCommand({
        QueueUrl: input, ReceiptHandle: message!.ReceiptHandle, VisibilityTimeout: 0,
      }), timeout());
    }
    const lost = await receive(dead);
    expect(JSON.parse(lost!.Body!).messageId).toBe(id);
    await remove(dead, lost!);
    const accepted = await post(data);
    expect(accepted.body.status).toBe('FAILED');
    expect(accepted.body.failureCode).toBe('INFRASTRUCTURE_ATTEMPTS_EXHAUSTED');
  } finally {
    await database.query(`DROP TRIGGER wager_test_fail_outbox ON outbox; DROP FUNCTION ${failFunction}();`);
  }
  await send('{ malformed');
  await consume((await receive(input))!, input, dead, processor);
  const invalid = await receive(dead);
  expect(invalid?.Body).toBe('{ malformed');
  await remove(dead, invalid!);
}, 15_000);

test('queda após commit e antes do ack: redelivery aplica um débito; restart mantém o resultado', async () => {
  const wallet = await open();
  const data = wager(wallet);
  const id = await send(data);
  const child = spawn(['test/worker-fixture.ts', 'crash']);
  expect(await child.exited).toBe(137);
  expect(await reconcile(wallet.id)).toBe('20.00');
  const redelivery = await receive(input);
  expect(redelivery?.Attributes?.ApproximateReceiveCount).toBe('2');
  await consume(redelivery!, input, dead, processor);
  await send(data, id);
  await consume((await receive(input))!, input, dead, processor);
  const inbox = await database.query('SELECT processed_at FROM inbox WHERE message_id=$1', [id]);
  expect(inbox.length).toBe(1);
  expect(inbox[0].processed_at).toBeInstanceOf(Date);
  const previous = [...processIds].find(child => child.pid === apiProcesses[0]?.pid)!;
  previous.kill('SIGTERM');
  await previous.exited;
  processIds.delete(previous);
  await start(0);
  expect((await post(data)).body.idempotentReplay).toBe(true);
  expect(await reconcile(wallet.id)).toBe('20.00');
}, 15_000);

test('dois publishers em processos distintos retomam a outbox confirmada', async () => {
  const wallet = await open();
  const countBefore = await database.query('SELECT event_id FROM outbox WHERE aggregate_id=$1 AND published_at IS NULL', [wallet.id]);
  expect(countBefore.length).toBe(2);
  const publishers = [spawn(['test/worker-fixture.ts', 'publish']), spawn(['test/worker-fixture.ts', 'publish'])];
  const codes = await Promise.all(publishers.map(async child => {
    const code = await child.exited;
    if (code !== 0) throw new Error(await new Response(child.stderr).text());
    return code;
  }));
  expect(codes).toEqual([0, 0]);
  const [row] = await database.query('SELECT count(*)::int AS count FROM outbox WHERE aggregate_id=$1 AND published_at IS NOT NULL', [wallet.id]);
  expect(row.count).toBe(2);
  const expected = new Set<string>(countBefore.map((record: { event_id: string }) => record.event_id));
  const received = new Set<string>();
  for (let index = 0; index < 200; index++) {
    const message = await receive(events, 0);
    if (!message) break;
    const event = JSON.parse(message.Body!);
    if (expected.has(event.eventId)) {
      expect(received.has(event.eventId)).toBe(false);
      received.add(event.eventId);
    }
    await remove(events, message);
  }
  expect(received).toEqual(expected);
}, 30_000);

test('uma falha no envio agenda nova tentativa sem marcar o evento como publicado', async () => {
  const wallet = await open();
  const invalidUrl = events.replace(queueNames.events, 'nonexistent-wager-' + randomUUID() + '.fifo');
  const [event] = await database.query('SELECT event_id FROM outbox WHERE aggregate_id=$1 ORDER BY event_id LIMIT 1', [wallet.id]);
  await database.query("UPDATE outbox SET next_attempt_at=now()-interval '1 day' WHERE event_id=$1", [event.event_id]);
  expect(await publishOne(invalidUrl)).toBe(true);
  const [scheduled] = await database.query('SELECT attempts,next_attempt_at,published_at FROM outbox WHERE event_id=$1', [event.event_id]);
  expect(scheduled.attempts).toBe(1);
  expect(scheduled.next_attempt_at.getTime()).toBeGreaterThan(Date.now());
  expect(scheduled.published_at).toBeNull();
  await database.query("UPDATE outbox SET next_attempt_at=now()-interval '1 day' WHERE event_id=$1", [event.event_id]);
  expect(await publishOne(events)).toBe(true);
  const [published] = await database.query('SELECT published_at FROM outbox WHERE event_id=$1', [event.event_id]);
  expect(published.published_at).toBeInstanceOf(Date);
});

test('serviço em modo normal consome SQS e publica evento após o commit', async () => {
  const wallet = await open();
  const data = wager(wallet);
  const messageId = await send(data);
  await start(3, 'on');
  let completed = false;
  for (let attempt = 0; attempt < 80; attempt++) {
    const [result] = await database.query(`SELECT
      EXISTS(SELECT 1 FROM inbox WHERE message_id=$1 AND processed_at IS NOT NULL) AS consumed,
      EXISTS(SELECT 1 FROM outbox WHERE aggregate_id=$2 AND event_type='WagerTransactionProcessed'
        AND payload->>'causationId'=$1 AND published_at IS NOT NULL) AS published
    `, [messageId, wallet.id]);
    if (result.consumed && result.published) { completed = true; break; }
    await sleep(100);
  }
  expect(completed).toBe(true);
  expect(await reconcile(wallet.id)).toBe('20.00');
}, 15_000);
