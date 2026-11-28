import { randomUUID } from 'node:crypto';
import type { Direction, LedgerEntry, MoneyProps, Wallet } from './domain';

export type Context = { correlationId: string; messageId?: string; causationId?: string };
type TransactionData = { transactionId: string; walletId: string; providerId: string; kind: string; status: string; balance?: MoneyProps; failureCode?: string };
type BalanceData = {
  walletId: string; transactionId: string; direction: Direction; money: MoneyProps;
  balanceBefore: MoneyProps; balanceAfter: MoneyProps; walletVersion: number;
};
export abstract class IntegrationEvent<T extends object> {
  abstract readonly eventType: string;
  abstract readonly version: number;
  readonly eventId = randomUUID();
  readonly data: Readonly<T>;
  protected constructor(readonly aggregateId: string, readonly occurredAt: Date, readonly context: Context, data: T) {
    this.data = Object.freeze({ ...data });
  }
  toJSON() {
    return {
      eventId: this.eventId, eventType: this.eventType, aggregateId: this.aggregateId,
      correlationId: this.context.correlationId, causationId: this.context.causationId,
      occurredAt: this.occurredAt.toISOString(), version: this.version, data: this.data,
    };
  }
}
export class WagerTransactionProcessed extends IntegrationEvent<TransactionData> {
  readonly eventType = 'WagerTransactionProcessed';
  readonly version = 1;
  static from(data: TransactionData, at: Date, context: Context) {
    return new WagerTransactionProcessed(data.walletId, at, context, data);
  }
}
export class WagerTransactionRejected extends IntegrationEvent<TransactionData> {
  readonly eventType = 'WagerTransactionRejected';
  readonly version = 1;
  static from(data: TransactionData, at: Date, context: Context) {
    return new WagerTransactionRejected(data.walletId, at, context, data);
  }
}
export class WagerTransactionPendingReference extends IntegrationEvent<TransactionData> {
  readonly eventType = 'WagerTransactionPendingReference';
  readonly version = 1;
  static from(data: TransactionData, at: Date, context: Context) {
    return new WagerTransactionPendingReference(data.walletId, at, context, data);
  }
}
export class WalletBalanceChanged extends IntegrationEvent<BalanceData> {
  readonly eventType = 'WalletBalanceChanged';
  readonly version = 1;
  static from(wallet: Wallet, entry: LedgerEntry, context: Context) {
    const { transactionId, direction, money, before, after, createdAt } = entry.state;
    return new WalletBalanceChanged(wallet.id, createdAt, context, {
      walletId: wallet.id, transactionId, direction, money: money.toJSON(), balanceBefore: before.toJSON(),
      balanceAfter: after.toJSON(), walletVersion: wallet.version,
    });
  }
}
