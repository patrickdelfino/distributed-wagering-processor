export type MoneyProps = { amount: string; currency: string };

export class InputError extends Error {}
export class CurrencyError extends Error {}
export class BalanceError extends Error {}

export class Money {
  private constructor(private readonly cents: bigint, readonly currency: string) {}

  static from(input: MoneyProps, allowNegative = false): Money {
    if (!input || typeof input.amount !== 'string' || typeof input.currency !== 'string'
      || !/^[A-Z]{3}$/.test(input.currency) || !/^-?\d{1,36}(?:\.\d{1,2})?$/.test(input.amount)
      || (!allowNegative && input.amount.startsWith('-'))) {
      throw new InputError('Valor monetário inválido');
    }
    const [whole, fraction = ''] = input.amount.replace(/^-/, '').split('.');
    const cents = BigInt(whole) * 100n + BigInt(fraction.padEnd(2, '0'));
    return new Money(input.amount.startsWith('-') ? -cents : cents, input.currency);
  }

  static zero(currency: string): Money { return Money.from({ amount: '0', currency }); }
  add(other: Money): Money {
    this.assertSameCurrency(other);
    return new Money(this.cents + other.cents, this.currency);
  }
  subtract(other: Money): Money { return this.add(other.negate()); }
  negate(): Money { return new Money(-this.cents, this.currency); }
  isZero(): boolean { return this.cents === 0n; }
  isPositive(): boolean { return this.cents > 0n; }
  isNegative(): boolean { return this.cents < 0n; }
  isLessThan(other: Money): boolean {
    this.assertSameCurrency(other);
    return this.cents < other.cents;
  }
  equals(other: Money): boolean {
    this.assertSameCurrency(other);
    return this.cents === other.cents;
  }
  private assertSameCurrency(other: Money): void {
    if (this.currency !== other.currency) throw new CurrencyError('Moedas diferentes');
  }
  toString(): string {
    const abs = this.isNegative() ? -this.cents : this.cents;
    return (this.isNegative() ? '-' : '') + String(abs / 100n) + '.' + String(abs % 100n).padStart(2, '0');
  }
  toJSON(): MoneyProps { return { amount: this.toString(), currency: this.currency }; }
}

export type Direction = 'DEBIT' | 'CREDIT';
type WalletState = { id: string; playerId: string; balance: Money; version: number; createdAt: Date; updatedAt: Date };
export class Wallet {
  private constructor(private readonly state: WalletState) {}
  static open(id: string, playerId: string, initial: Money, now: Date): Wallet {
    if (initial.isNegative()) throw new BalanceError();
    return new Wallet({ id, playerId, balance: initial, version: 1, createdAt: now, updatedAt: now });
  }
  static rehydrate(state: WalletState): Wallet { return new Wallet({ ...state }); }
  get id() { return this.state.id; }
  get playerId() { return this.state.playerId; }
  get currency() { return this.balance.currency; }
  get balance() { return this.state.balance; }
  get version() { return this.state.version; }
  get updatedAt() { return this.state.updatedAt; }
  apply(direction: Direction, money: Money, at: Date): { before: Money; after: Money } {
    if (!money.isPositive()) throw new InputError('Movimentação precisa ser positiva');
    const before = this.balance;
    const after = direction === 'DEBIT' ? before.subtract(money) : before.add(money);
    if (after.isNegative()) throw new BalanceError();
    this.state.balance = after;
    this.state.version++;
    this.state.updatedAt = at;
    return { before, after };
  }
}

export const kinds = ['BET', 'WIN', 'LOSS', 'REFUND', 'ROLLBACK'] as const;
export type PublicKind = typeof kinds[number];
export type Kind = PublicKind | 'OPENING';
export type Status = 'PENDING' | 'PENDING_REFERENCE' | 'PROCESSED' | 'REJECTED' | 'FAILED';
export type Failure = 'WALLET_SCOPE_MISMATCH' | 'CURRENCY_MISMATCH' | 'INSUFFICIENT_FUNDS'
  | 'REVERSAL_INSUFFICIENT_FUNDS' | 'REFERENCE_SCOPE_MISMATCH' | 'REFERENCE_KIND_INVALID'
  | 'REFERENCE_NOT_PROCESSED' | 'REFERENCE_AMOUNT_MISMATCH' | 'REFERENCE_ALREADY_REVERSED'
  | 'REFERENCE_NOT_FOUND' | 'BALANCE_LIMIT_EXCEEDED' | 'INFRASTRUCTURE_ATTEMPTS_EXHAUSTED';

export type Command = {
  providerId: string; externalTransactionId: string; idempotencyKey: string; playerId: string;
  walletId: string; roundId: string; gameId: string; kind: PublicKind; money: Money;
  referenceExternalTransactionId?: string;
};

export type TransactionState = {
  id: string; command: Command; payloadHash: string; status: Status;
  referenceId?: string; failure?: Failure; processedAt?: Date;
};

export class WagerTransaction {
  private constructor(private readonly state: TransactionState) {}
  static create(id: string, command: Command, payloadHash: string): WagerTransaction {
    if ((command.kind === 'REFUND' || command.kind === 'ROLLBACK') && !command.referenceExternalTransactionId) {
      throw new InputError('Referência obrigatória');
    }
    return new WagerTransaction({ id, command, payloadHash, status: 'PENDING' });
  }
  static rehydrate(state: TransactionState): WagerTransaction { return new WagerTransaction({ ...state }); }
  get id() { return this.state.id; }
  get command() { return this.state.command; }
  get status() { return this.state.status; }
  get referenceId() { return this.state.referenceId; }
  get failure() { return this.state.failure; }
  get processedAt() { return this.state.processedAt; }
  matchesPayload(hash: string) { return this.state.payloadHash === hash; }
  isTerminal() { return !['PENDING', 'PENDING_REFERENCE'].includes(this.status); }
  markPendingReference() { this.transition('PENDING_REFERENCE'); }
  markProcessed(at: Date, referenceId?: string) {
    this.transition('PROCESSED');
    this.state.processedAt = at;
    this.state.referenceId = referenceId;
  }
  reject(code: Failure, at: Date) {
    this.transition('REJECTED');
    this.state.failure = code;
    this.state.processedAt = at;
  }
  fail(code: Failure, at: Date) {
    this.transition('FAILED');
    this.state.failure = code;
    this.state.processedAt = at;
  }
  private transition(status: Status) {
    if (this.isTerminal()) throw new Error('Transação terminal');
    this.state.status = status;
  }
}

export type LedgerState = {
  id: string; walletId: string; transactionId: string; direction: Direction; money: Money;
  before: Money; after: Money; createdAt: Date;
};
export class LedgerEntry {
  private constructor(readonly state: Readonly<LedgerState>) {}
  static create(state: LedgerState): LedgerEntry {
    const entry = LedgerEntry.rehydrate(state);
    if (!state.money.isPositive() || state.before.isNegative() || state.after.isNegative() || !entry.isBalanced()) {
      throw new BalanceError('Lançamento inconsistente');
    }
    return entry;
  }
  static rehydrate(state: LedgerState): LedgerEntry { return new LedgerEntry(Object.freeze({ ...state })); }
  isBalanced(): boolean {
    const { before, after, direction, money } = this.state;
    return (direction === 'DEBIT' ? before.subtract(money) : before.add(money)).equals(after);
  }
}

export function directionFor(kind: Kind, referenceDirection?: Direction): Direction | undefined {
  switch (kind) {
    case 'BET': return 'DEBIT';
    case 'OPENING':
    case 'WIN':
    case 'REFUND': return 'CREDIT';
    case 'LOSS': return undefined;
    case 'ROLLBACK':
      if (!referenceDirection) throw new Error('Direção da referência obrigatória');
      return referenceDirection === 'DEBIT' ? 'CREDIT' : 'DEBIT';
  }
}

export class InboxMessage {
  private constructor(
    readonly consumerName: string, readonly messageId: string, readonly payloadHash: string,
    readonly receivedAt: Date, private processed?: Date,
  ) {}
  static receive(consumer: string, id: string, hash: string, at: Date) {
    return new InboxMessage(consumer, id, hash, at);
  }
  static rehydrate(consumer: string, id: string, hash: string, at: Date, processed?: Date) {
    return new InboxMessage(consumer, id, hash, at, processed);
  }
  get processedAt() { return this.processed; }
  markProcessed(at: Date) { this.processed ??= at; }
}

export function backoffSeconds(attempt: number): number { return Math.min(2 ** Math.min(attempt, 8), 256); }

export class OutboxMessage {
  private constructor(
    readonly eventId: string, readonly payload: Readonly<Record<string, unknown>>,
    private attemptCount: number, private next: Date | null, private published: Date | null,
  ) {}
  static enqueue(id: string, payload: Readonly<Record<string, unknown>>, at: Date) {
    return new OutboxMessage(id, payload, 0, at, null);
  }
  static rehydrate(id: string, payload: Readonly<Record<string, unknown>>, attempts: number, next: Date, published: Date | null) {
    return new OutboxMessage(id, payload, attempts, next, published);
  }
  get attempts() { return this.attemptCount; }
  get nextAttemptAt() { return this.next; }
  get publishedAt() { return this.published; }
  markPublished(at: Date) { this.published = at; }
  scheduleRetry(at: Date) {
    this.attemptCount++;
    this.next = new Date(at.getTime() + backoffSeconds(this.attemptCount) * 1000);
  }
}
