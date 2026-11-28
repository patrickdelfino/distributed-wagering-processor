import { randomUUID } from 'node:crypto';
import { inboxHash, payloadHash } from './contracts';
import { atomic, database, postgresCode, type Sql } from './database';
import { BalanceError, InboxMessage, LedgerEntry, Money, Wallet, WagerTransaction, backoffSeconds, directionFor, type Command, type Failure } from './domain';
import { WagerTransactionPendingReference, WagerTransactionProcessed, WagerTransactionRejected, WalletBalanceChanged, type Context } from './events';
import { enqueue, hydrateTransaction, insertLedger, loadWallet, referenceDirection, rows, walletResponse, type Result, type TransactionRow } from './store';
import { duplicates, latency, lockConflicts, log, retries, transactions } from './telemetry';

export class Conflict extends Error {
  constructor(readonly code: string) { super(code); }
}
export class NotFound extends Error {}
const consumer = 'wager-processor-v1';
const maxReferenceAttempts = 7;
const upperBalance = Money.from({ amount: '999999999999999999999999999999999999.99', currency: 'BRL' });
type Outcome = { result: Result; replay: boolean; emitStatus?: boolean };

export class Processor {
  async open(playerId: string, initial: Money, context: Context) {
    const now = new Date();
    const wallet = Wallet.open(randomUUID(), playerId, initial, now);
    try {
      await atomic(async db => {
        await db.query('INSERT INTO wallets(id,player_id,currency,balance,created_at,updated_at) VALUES($1,$2,$3,$4,$5,$5)',
          [wallet.id, playerId, initial.currency, initial.toString(), now]);
        if (initial.isZero()) return;
        const id = randomUUID();
        const result: Result = { transactionId: id, status: 'PROCESSED', balance: initial.toJSON() };
        await db.query(`INSERT INTO wager_transactions(id,provider_id,external_id,idempotency_key,payload_hash,wallet_id,
          player_id,round_id,game_id,kind,amount,currency,status,processed_at,created_at,result,context)
          VALUES($1,'__internal__',$1::uuid::text,$2,'internal',$3,$4,'opening','opening','OPENING',$5,$6,'PROCESSED',$7,$7,$8,$9)`,
        [id, '__internal__:' + id, wallet.id, playerId, initial.toString(), initial.currency, now, result, context]);
        const entry = LedgerEntry.create({
          id: randomUUID(), walletId: wallet.id, transactionId: id, direction: 'CREDIT',
          money: initial, before: Money.zero(initial.currency), after: initial, createdAt: now,
        });
        await insertLedger(db, entry);
        await enqueue(db, WagerTransactionProcessed.from({
          ...result, walletId: wallet.id, providerId: '__internal__', kind: 'OPENING',
        }, now, context));
        await enqueue(db, WalletBalanceChanged.from(wallet, entry, context));
      });
    } catch (error) {
      if (postgresCode(error) === '23505' && (error as { constraint?: string }).constraint === 'wallet_player_currency') {
        throw new Conflict('WALLET_ALREADY_EXISTS');
      }
      throw error;
    }
    if (initial.isPositive()) transactions.inc({ status: 'PROCESSED' });
    return walletResponse(wallet);
  }

  async submit(input: Command, context: Context, exhausted = false): Promise<Outcome> {
    const source = context.messageId ? 'sqs' : 'http';
    const finish = latency.startTimer({ source });
    const hash = payloadHash(input);
    try {
      const outcome = await atomic(async db => {
        const now = new Date();
        const inbox = context.messageId && !exhausted ? await this.claimInbox(db, input, context.messageId, now) : undefined;
        const previous = await this.findReplay(db, input, hash);
        if (previous) {
          if (inbox) await this.completeInbox(db, inbox, now);
          return { result: previous.result, replay: true };
        }
        // Serialize HTTP and SQS writers before reading the balance used for the decision.
        const wallet = await loadWallet(db, input.walletId, true);
        if (!wallet) throw new NotFound('WALLET_NOT_FOUND');
        const entity = WagerTransaction.create(randomUUID(), input, hash);
        const [created] = await rows<{ id: string }>(db, `INSERT INTO wager_transactions(id,provider_id,external_id,idempotency_key,
          payload_hash,wallet_id,player_id,round_id,game_id,kind,amount,currency,reference_external_id,status,created_at,context)
          VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,'PENDING',$14,$15) ON CONFLICT DO NOTHING RETURNING id`,
        [entity.id, input.providerId, input.externalTransactionId, input.idempotencyKey, hash, input.walletId, input.playerId,
          input.roundId, input.gameId, input.kind, input.money.toString(), input.money.currency, input.referenceExternalTransactionId ?? null, now, context]);
        if (!created) {
          const concurrent = await this.findReplay(db, input, hash);
          if (!concurrent) throw new Error('Conflito sem transação visível');
          if (inbox) await this.completeInbox(db, inbox, now);
          return { result: concurrent.result, replay: true };
        }

        if (exhausted) entity.fail('INFRASTRUCTURE_ATTEMPTS_EXHAUSTED', now);
        const result = exhausted
          ? await this.save(db, entity, wallet, context, now, 0, null, true)
          : await this.apply(db, entity, wallet, context, now, 0);
        if (inbox) await this.completeInbox(db, inbox, now);
        return { result, replay: false, emitStatus: true };
      });
      this.report(outcome, input, context, source);
      return outcome;
    } catch (error) {
      this.countLock(error);
      throw error;
    } finally { finish(); }
  }

  async pendingTick(stopping = () => false) {
    // Read candidates without locking them. Every path that writes takes the wallet lock first.
    const candidates = await rows<Pick<TransactionRow, 'id' | 'wallet_id'>>(database,
      "SELECT id,wallet_id FROM wager_transactions WHERE status='PENDING_REFERENCE' AND reference_due_at <= now() ORDER BY reference_due_at,id LIMIT 16");
    for (const candidate of candidates) {
      if (stopping()) break;
      const finish = latency.startTimer({ source: 'reference' });
      try {
        const completed = await atomic(async db => {
          const wallet = await loadWallet(db, candidate.wallet_id, true);
          const [row] = await rows<TransactionRow>(db,
            "SELECT * FROM wager_transactions WHERE id=$1 AND status='PENDING_REFERENCE' AND reference_due_at <= now()", [candidate.id]);
          if (!row || !wallet) return;
          const entity = hydrateTransaction(row);
          const result = await this.apply(db, entity, wallet, row.context, new Date(), row.reference_attempts + 1);
          return { input: entity.command, context: row.context, result };
        });
        if (completed) {
          retries.inc({ source: 'reference' });
          if (completed.result.status !== 'PENDING_REFERENCE') {
            this.report({ result: completed.result, replay: false, emitStatus: true }, completed.input, completed.context, 'reference');
          }
        }
      } catch (error) {
        this.countLock(error);
        log('warn', 'reference_retry_error', undefined, { transactionId: candidate.id, walletId: candidate.wallet_id });
      } finally { finish(); }
    }
  }

  private async findReplay(db: Sql, input: Command, hash: string) {
    const matches = await rows<TransactionRow>(db,
      'SELECT * FROM wager_transactions WHERE idempotency_key=$1 OR (provider_id=$2 AND external_id=$3)',
      [input.idempotencyKey, input.providerId, input.externalTransactionId]);
    const existing = matches.find(row => row.idempotency_key === input.idempotencyKey);
    if (existing) {
      if (!hydrateTransaction(existing).matchesPayload(hash)) throw new Conflict('IDEMPOTENCY_PAYLOAD_MISMATCH');
      return existing;
    }
    if (matches.length) throw new Conflict('EXTERNAL_TRANSACTION_ALREADY_EXISTS');
  }

  private async claimInbox(db: Sql, input: Command, id: string, now: Date) {
    const incoming = InboxMessage.receive(consumer, id, inboxHash(input), now);
    await db.query('INSERT INTO inbox(consumer_name,message_id,payload_hash,received_at) VALUES($1,$2,$3,$4) ON CONFLICT DO NOTHING',
      [incoming.consumerName, incoming.messageId, incoming.payloadHash, now]);
    const [row] = await rows<{ payload_hash: string; received_at: Date; processed_at: Date | null }>(db,
      'SELECT payload_hash,received_at,processed_at FROM inbox WHERE consumer_name=$1 AND message_id=$2 FOR UPDATE', [consumer, id]);
    if (row.payload_hash !== incoming.payloadHash) throw new Conflict('INBOX_PAYLOAD_MISMATCH');
    return InboxMessage.rehydrate(consumer, id, row.payload_hash, row.received_at, row.processed_at ?? undefined);
  }

  private async completeInbox(db: Sql, inbox: InboxMessage, now: Date) {
    if (inbox.processedAt) return;
    inbox.markProcessed(now);
    await db.query('UPDATE inbox SET processed_at=$3 WHERE consumer_name=$1 AND message_id=$2', [inbox.consumerName, inbox.messageId, inbox.processedAt]);
  }

  private async apply(db: Sql, entity: WagerTransaction, wallet: Wallet, context: Context, now: Date, attempts: number): Promise<Result> {
    const input = entity.command;
    const reject = (code: Failure) => {
      entity.reject(code, now);
      return this.save(db, entity, wallet, context, now, attempts, null, true);
    };
    if (wallet.playerId !== input.playerId) return reject('WALLET_SCOPE_MISMATCH');
    if (wallet.currency !== input.money.currency) return reject('CURRENCY_MISMATCH');

    let reference: TransactionRow | undefined;
    const reversing = input.kind === 'REFUND' || input.kind === 'ROLLBACK';
    if (input.referenceExternalTransactionId) {
      [reference] = await rows<TransactionRow>(db, 'SELECT * FROM wager_transactions WHERE provider_id=$1 AND external_id=$2',
        [input.providerId, input.referenceExternalTransactionId]);
      if (reference && (reference.wallet_id !== input.walletId || reference.player_id !== input.playerId
        || reference.currency !== input.money.currency || reference.round_id !== input.roundId)) return reject('REFERENCE_SCOPE_MISMATCH');
      if (reference && !(input.kind === 'ROLLBACK' ? ['BET', 'WIN', 'REFUND'].includes(reference.kind) : reference.kind === 'BET')) {
        return reject('REFERENCE_KIND_INVALID');
      }
      if (!reference || reference.status === 'PENDING' || reference.status === 'PENDING_REFERENCE') {
        if (attempts >= maxReferenceAttempts) return reject('REFERENCE_NOT_FOUND');
        if (entity.status === 'PENDING') entity.markPendingReference();
        const due = new Date(now.getTime() + backoffSeconds(attempts + 1) * 1000);
        return this.save(db, entity, wallet, context, now, attempts, due, attempts === 0);
      }
      if (reference.status !== 'PROCESSED') return reject('REFERENCE_NOT_PROCESSED');
      if (reversing) {
        if (!input.money.equals(Money.from({ amount: reference.amount, currency: reference.currency }))) return reject('REFERENCE_AMOUNT_MISMATCH');
        const [prior] = await rows<{ id: string }>(db, `SELECT r.id FROM wager_transactions r
          WHERE r.reference_id=$1 AND r.status='PROCESSED' AND r.kind IN ('REFUND','ROLLBACK')
          AND (r.kind=$2 OR r.kind='ROLLBACK' OR NOT EXISTS (
            SELECT 1 FROM wager_transactions undo WHERE undo.reference_id=r.id AND undo.kind='ROLLBACK' AND undo.status='PROCESSED'
          )) LIMIT 1`, [reference.id, input.kind]);
        if (prior) return reject('REFERENCE_ALREADY_REVERSED');
      }
    }
    const direction = directionFor(input.kind, input.kind === 'ROLLBACK' && reference ? await referenceDirection(db, reference.id) : undefined);
    if (direction === 'CREDIT' && wallet.currency === 'BRL' && upperBalance.isLessThan(wallet.balance.add(input.money))) {
      return reject('BALANCE_LIMIT_EXCEEDED');
    }
    let entry: LedgerEntry | undefined;
    if (direction) {
      try {
        const { before, after } = wallet.apply(direction, input.money, now);
        entry = LedgerEntry.create({
          id: randomUUID(), walletId: wallet.id, transactionId: entity.id,
          direction, money: input.money, before, after, createdAt: now,
        });
      } catch (error) {
        if (!(error instanceof BalanceError)) throw error;
        return reject(reversing ? 'REVERSAL_INSUFFICIENT_FUNDS' : 'INSUFFICIENT_FUNDS');
      }
    }
    entity.markProcessed(now, reference?.id);
    const result = await this.save(db, entity, wallet, context, now, attempts, null, true);
    if (entry) {
      await insertLedger(db, entry);
      await db.query('UPDATE wallets SET balance=$2,version=$3,updated_at=$4 WHERE id=$1',
        [wallet.id, wallet.balance.toString(), wallet.version, wallet.updatedAt]);
      await enqueue(db, WalletBalanceChanged.from(wallet, entry, context));
    }
    return result;
  }

  private async save(db: Sql, entity: WagerTransaction, wallet: Wallet, context: Context, now: Date, attempts: number, due: Date | null, emit: boolean) {
    const result: Result = { transactionId: entity.id, status: entity.status, balance: wallet.balance.toJSON(), failureCode: entity.failure };
    await db.query(`UPDATE wager_transactions SET status=$2,processed_at=$3,reference_id=$4,failure_code=$5,
      result=$6,reference_attempts=$7,reference_due_at=$8 WHERE id=$1`,
    [entity.id, entity.status, entity.processedAt ?? null, entity.referenceId ?? null, entity.failure ?? null, result, attempts, due]);
    if (emit) {
      const data = { ...result, walletId: wallet.id, providerId: entity.command.providerId, kind: entity.command.kind };
      if (entity.status === 'PROCESSED') await enqueue(db, WagerTransactionProcessed.from(data, now, context));
      if (entity.status === 'REJECTED') await enqueue(db, WagerTransactionRejected.from(data, now, context));
      if (entity.status === 'PENDING_REFERENCE') await enqueue(db, WagerTransactionPendingReference.from(data, now, context));
    }
    return result;
  }

  private countLock(error: unknown) {
    if (['55P03', '40P01'].includes(postgresCode(error) ?? '')) lockConflicts.inc();
  }

  private report(outcome: Outcome, input: Command, context: Context, source: string) {
    if (outcome.replay) duplicates.inc({ source });
    if (outcome.emitStatus) transactions.inc({ status: outcome.result.status });
    log('info', outcome.replay ? 'wager_replayed' : 'wager_' + outcome.result.status.toLowerCase(), context, {
      transactionId: outcome.result.transactionId, walletId: input.walletId, providerId: input.providerId, code: outcome.result.failureCode,
    });
  }
}
