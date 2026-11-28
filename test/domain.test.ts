import { describe, expect, test } from 'bun:test';
import { command, payloadHash } from '../src/contracts';
import { BalanceError, CurrencyError, InputError, LedgerEntry, Money, Wallet, WagerTransaction, directionFor } from '../src/domain';

const brl = (amount: string) => Money.from({ amount, currency: 'BRL' });
const now = new Date();
const id = '0192f28f-5dc0-7d58-bdb2-814ad6a0f4a1';
const data = {
  providerId: 'provider', externalTransactionId: 'bet', playerId: id, walletId: id, roundId: 'round',
  gameId: 'game', kind: 'BET', money: { amount: '0.1', currency: 'BRL' },
};

describe('Money', () => {
  test('aritmética exata, serialização com escala fixa e imutabilidade', () => {
    const initial = brl('0.1');
    expect(initial.add(brl('0.2')).toString()).toBe('0.30');
    expect(initial.toString()).toBe('0.10');
    expect(initial.negate().toJSON()).toEqual({ amount: '-0.10', currency: 'BRL' });
    expect(initial.subtract(brl('0.10')).isZero()).toBe(true);
    expect(brl('9007199254740993.01').add(brl('0.01')).toString()).toBe('9007199254740993.02');
  });
  test('rejeita valores inválidos e precisão excedente sem arredondar', () => {
    for (const amount of ['', 'NaN', 'Infinity', '1e2', '-0.01', '1.001', '1.230', '1,00', ' 1.00']) {
      expect(() => brl(amount)).toThrow(InputError);
    }
    expect(() => brl('1').add(Money.from({ amount: '1', currency: 'USD' }))).toThrow(CurrencyError);
  });
  test('bloqueia amount numérico, moeda externa e operação interna nos contratos', () => {
    expect(() => command({ ...data, money: { amount: 2, currency: 'BRL' } }, 'key')).toThrow(InputError);
    expect(() => command({ ...data, money: { amount: '2', currency: 'USD' } }, 'key')).toThrow(InputError);
    expect(() => command({ ...data, kind: 'OPENING' }, 'key')).toThrow(InputError);
  });
});

test('Wallet versiona apenas a movimentação aplicada e rejeita saldo negativo', () => {
  const wallet = Wallet.open(id, id, brl('100'), now);
  expect(wallet.version).toBe(1);
  const { before, after } = wallet.apply('DEBIT', brl('80'), now);
  expect(after.toString()).toBe('20.00');
  expect(wallet.version).toBe(2);
  expect(() => wallet.apply('DEBIT', brl('80'), now)).toThrow(BalanceError);
  expect(() => wallet.apply('CREDIT', Money.zero('USD').add(Money.from({ amount: '1', currency: 'USD' })), now)).toThrow(CurrencyError);
  expect(wallet.version).toBe(2);
  expect(LedgerEntry.create({ id, walletId: id, transactionId: id, direction: 'DEBIT', money: brl('80'), before, after, createdAt: now }).isBalanced()).toBe(true);
  expect(() => LedgerEntry.create({ id, walletId: id, transactionId: id, direction: 'CREDIT', money: brl('80'), before, after, createdAt: now })).toThrow(BalanceError);
});

test('tipos de transação e referência, falha terminal e reversão da direção', () => {
  expect(directionFor('BET')).toBe('DEBIT');
  expect(directionFor('WIN')).toBe('CREDIT');
  expect(directionFor('LOSS')).toBeUndefined();
  expect(directionFor('REFUND')).toBe('CREDIT');
  expect(directionFor('ROLLBACK', 'CREDIT')).toBe('DEBIT');
  expect(directionFor('ROLLBACK', 'DEBIT')).toBe('CREDIT');
  for (const kind of ['REFUND', 'ROLLBACK']) expect(() => command({ ...data, kind }, 'key')).toThrow(InputError);
  const input = command({ ...data, kind: 'REFUND', referenceExternalTransactionId: 'older' }, 'key');
  const entity = WagerTransaction.create(id, input, payloadHash(input));
  entity.markPendingReference();
  entity.reject('REFERENCE_NOT_FOUND', now);
  expect(entity.isTerminal()).toBe(true);
  expect(() => entity.markProcessed(now, id)).toThrow();
});

test('hash canônico ignora header e metadados, detecta mudança de negócio', () => {
  const initial = command(data, 'key');
  const equal = command({ ...data, money: { currency: 'BRL', amount: '0.10' }, extra: 'transport' }, 'other');
  const different = command({ ...data, roundId: 'another' }, 'key');
  const entity = WagerTransaction.create(id, initial, payloadHash(initial));
  expect(entity.matchesPayload(payloadHash(equal))).toBe(true);
  expect(entity.matchesPayload(payloadHash(different))).toBe(false);
});
