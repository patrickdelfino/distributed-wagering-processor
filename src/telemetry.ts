import { Counter, Gauge, Histogram, Registry } from 'prom-client';
import type { Context } from './events';

export const registry = new Registry();
export const transactions = new Counter({ name: 'wager_transactions_total', help: 'Committed statuses', labelNames: ['status'], registers: [registry] });
export const duplicates = new Counter({ name: 'wager_duplicates_total', help: 'Persistent duplicate detections', labelNames: ['source'], registers: [registry] });
export const retries = new Counter({ name: 'wager_retries_total', help: 'Retries scheduled', labelNames: ['source'], registers: [registry] });
export const dlq = new Counter({ name: 'wager_dlq_sent_total', help: 'Explicit dead letter sends', registers: [registry] });
export const dlqDepth = new Gauge({ name: 'wager_dlq_visible', help: 'Approximate visible dead letters, including broker redrive', registers: [registry] });
export const lockConflicts = new Counter({ name: 'wager_lock_conflicts_total', help: 'Lock waits exceeding timeout or deadlocks', registers: [registry] });
export const lag = new Gauge({ name: 'wager_outbox_lag_seconds', help: 'Age of oldest unpublished event', registers: [registry] });
export const latency = new Histogram({ name: 'wager_processing_seconds', help: 'End-to-end use case duration', labelNames: ['source'], registers: [registry] });
export const divergence = new Counter({ name: 'wager_reconciliation_divergences_total', help: 'Reconciliation divergences', registers: [registry] });

export function log(level: 'info' | 'warn' | 'error', event: string, context?: Context, ids?: { transactionId?: string; walletId?: string; providerId?: string; code?: string }) {
  console[level === 'info' ? 'log' : level](JSON.stringify({
    level, event, at: new Date().toISOString(), correlationId: context?.correlationId ?? null,
    messageId: context?.messageId ?? null, transactionId: ids?.transactionId ?? null,
    walletId: ids?.walletId ?? null, providerId: ids?.providerId ?? null, code: ids?.code,
  }));
}
