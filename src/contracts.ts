import { createHash } from 'node:crypto';
import { InputError, Money, kinds, type Command, type PublicKind } from './domain';

export type RecordInput = Record<string, unknown>;
export function record(value: unknown): RecordInput {
  if (!value || typeof value !== 'object' || Array.isArray(value)) throw new InputError('Objeto JSON obrigatório');
  return value as RecordInput;
}
export function text(value: unknown, field: string): string {
  if (typeof value !== 'string' || !value.trim() || value !== value.trim() || value.length > 200 || value.includes('\0')) {
    throw new InputError(field + ' inválido');
  }
  return value;
}
export function uuid(value: unknown, field: string): string {
  const id = text(value, field).toLowerCase();
  if (!/^[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}$/.test(id)) throw new InputError(field + ' inválido');
  return id;
}
export function money(value: unknown): Money {
  const input = record(value);
  const parsed = Money.from({ amount: text(input.amount, 'amount'), currency: text(input.currency, 'currency') });
  if (parsed.currency !== 'BRL') throw new InputError('Somente BRL é aceito na entrada');
  return parsed;
}
export function command(value: unknown, key: unknown): Command {
  const input = record(value);
  const kind = text(input.kind, 'kind') as PublicKind;
  if (!kinds.includes(kind)) throw new InputError('kind inválido');
  const amount = money(input.money);
  if (kind !== 'LOSS' && !amount.isPositive()) throw new InputError('Valor incompatível com o tipo');
  const externalTransactionId = text(input.externalTransactionId, 'externalTransactionId');
  const referenceExternalTransactionId = input.referenceExternalTransactionId === undefined
    ? undefined : text(input.referenceExternalTransactionId, 'referenceExternalTransactionId');
  if ((kind === 'REFUND' || kind === 'ROLLBACK') && !referenceExternalTransactionId) throw new InputError('Referência obrigatória');
  if ((kind === 'BET' || kind === 'LOSS') && referenceExternalTransactionId) throw new InputError('Referência não permitida');
  if (referenceExternalTransactionId === externalTransactionId) throw new InputError('Autorreferência inválida');
  const providerId = text(input.providerId, 'providerId');
  if (providerId === '__internal__') throw new InputError('providerId reservado');
  const idempotencyKey = text(key, 'idempotencyKey');
  if (idempotencyKey.startsWith('__internal__:')) throw new InputError('idempotencyKey reservada');
  return {
    idempotencyKey, providerId, externalTransactionId,
    playerId: uuid(input.playerId, 'playerId'), walletId: uuid(input.walletId, 'walletId'),
    roundId: text(input.roundId, 'roundId'), gameId: text(input.gameId, 'gameId'),
    kind, money: amount, referenceExternalTransactionId,
  };
}
function canonical(value: unknown): unknown {
  if (Array.isArray(value)) return value.map(canonical);
  if (value && typeof value === 'object') {
    return Object.fromEntries(Object.entries(value).sort(([a], [b]) => a < b ? -1 : a > b ? 1 : 0)
      .map(([key, child]) => [key, canonical(child)]));
  }
  return value;
}
export function payloadHash({ idempotencyKey: _key, ...fields }: Command): string {
  return createHash('sha256').update(JSON.stringify(canonical({ ...fields, money: fields.money.toJSON() }))).digest('hex');
}
export function inboxHash(input: Command): string {
  return createHash('sha256').update(JSON.stringify([input.idempotencyKey, payloadHash(input)])).digest('hex');
}
