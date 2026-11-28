import type { Sql } from './database';
import { LedgerEntry, Money, OutboxMessage, Wallet, WagerTransaction, type Direction, type Failure, type Kind, type PublicKind, type Status } from './domain';
import type { Context, IntegrationEvent } from './events';

export type Result = { transactionId: string; status: Status; balance?: ReturnType<Money['toJSON']>; failureCode?: Failure };
export type TransactionRow = {
  id: string; provider_id: string; external_id: string; idempotency_key: string; payload_hash: string;
  wallet_id: string; player_id: string; round_id: string; game_id: string; kind: Kind; amount: string; currency: string;
  reference_external_id: string | null; reference_id: string | null; status: Status; failure_code: Failure | null;
  processed_at: Date | null; created_at: Date; context: Context; result: Result; reference_attempts: number;
};
export type WalletRow = { id: string; player_id: string; balance: string; currency: string; version: number; created_at: Date; updated_at: Date };

export async function rows<T>(db: Sql, statement: string, parameters?: unknown[]): Promise<T[]> {
  return await db.query(statement, parameters) as T[];
}
export function hydrateWallet(row: WalletRow): Wallet {
  return Wallet.rehydrate({
    id: row.id, playerId: row.player_id, balance: Money.from({ amount: row.balance, currency: row.currency }),
    version: row.version, createdAt: row.created_at, updatedAt: row.updated_at,
  });
}
export function hydrateTransaction(row: TransactionRow): WagerTransaction {
  if (row.kind === 'OPENING') throw new Error('Abertura interna já terminal');
  return WagerTransaction.rehydrate({
    id: row.id, payloadHash: row.payload_hash, status: row.status, referenceId: row.reference_id ?? undefined,
    failure: row.failure_code ?? undefined, processedAt: row.processed_at ?? undefined,
    command: {
      providerId: row.provider_id, externalTransactionId: row.external_id, idempotencyKey: row.idempotency_key,
      walletId: row.wallet_id, playerId: row.player_id, roundId: row.round_id, gameId: row.game_id,
      kind: row.kind as PublicKind, money: Money.from({ amount: row.amount, currency: row.currency }),
      referenceExternalTransactionId: row.reference_external_id ?? undefined,
    },
  });
}
export async function loadWallet(db: Sql, id: string, lock = false): Promise<Wallet | undefined> {
  const [row] = await rows<WalletRow>(db, 'SELECT * FROM wallets WHERE id=$1' + (lock ? ' FOR UPDATE' : ''), [id]);
  return row && hydrateWallet(row);
}
export function walletResponse(wallet: Wallet) {
  return { id: wallet.id, playerId: wallet.playerId, balance: wallet.balance.toJSON(), version: wallet.version };
}
export async function insertLedger(db: Sql, entry: LedgerEntry) {
  const { id, walletId, transactionId, direction, money, before, after, createdAt } = entry.state;
  await db.query(`INSERT INTO wallet_ledger(id,wallet_id,transaction_id,direction,amount,currency,balance_before,balance_after,created_at)
    VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9)`,
  [id, walletId, transactionId, direction, money.toString(), money.currency, before.toString(), after.toString(), createdAt]);
}
export async function enqueue<T extends object>(db: Sql, event: IntegrationEvent<T>) {
  const message = OutboxMessage.enqueue(event.eventId, event.toJSON(), event.occurredAt);
  await db.query(`INSERT INTO outbox(event_id,aggregate_id,event_type,payload,occurred_at,next_attempt_at)
    VALUES($1,$2,$3,$4,$5,$6)`,
  [message.eventId, event.aggregateId, event.eventType, message.payload, event.occurredAt, message.nextAttemptAt]);
}
export async function referenceDirection(db: Sql, referenceId: string): Promise<Direction | undefined> {
  const [entry] = await rows<{ direction: Direction }>(db, 'SELECT direction FROM wallet_ledger WHERE transaction_id=$1', [referenceId]);
  return entry?.direction;
}
