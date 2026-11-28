import { ArgumentsHost, Body, Catch, Controller, Get, Header, Headers, HttpException, Inject, Injectable, Module, Param, Post, Query, Res, UseGuards, type CanActivate, type ExceptionFilter } from '@nestjs/common';
import { randomUUID } from 'node:crypto';
import { command, money, record, text, uuid } from './contracts';
import { atomic, database, postgresCode } from './database';
import { InputError, Money, type Direction } from './domain';
import { Conflict, NotFound, Processor } from './processor';
import { queueNames, queueUrl } from './queues';
import { loadWallet, rows, walletResponse, type TransactionRow } from './store';
import { divergence, log, registry } from './telemetry';

type Response = { status(code: number): Response; json(body: unknown): void; setHeader(name: string, value: string): void };
const notFound = () => new NotFound('NOT_FOUND');

@Injectable()
class ProviderIdentityGuard implements CanActivate {
  // Extension point for verified OIDC claims and provider authorization.
  canActivate() { return true; }
}
function context(id: string | undefined) {
  return { correlationId: id === undefined ? randomUUID() : text(id, 'correlationId') };
}
function view(row: TransactionRow) {
  return {
    ...row.result, providerId: row.provider_id, externalTransactionId: row.external_id,
    walletId: row.wallet_id, playerId: row.player_id, roundId: row.round_id, gameId: row.game_id,
    kind: row.kind, money: { amount: row.amount, currency: row.currency },
    referenceExternalTransactionId: row.reference_external_id ?? undefined,
    referenceTransactionId: row.reference_id ?? undefined, createdAt: row.created_at, processedAt: row.processed_at,
  };
}

@Controller()
@UseGuards(ProviderIdentityGuard)
class FinancialApi {
  constructor(@Inject(Processor) private readonly processor: Processor) {}

  @Post('wallets')
  open(@Body() body: unknown, @Headers('x-correlation-id') id: string | undefined) {
    const input = record(body);
    return this.processor.open(uuid(input.playerId, 'playerId'), money(input.initialBalance), context(id));
  }

  @Post('wagering/transactions')
  async submit(
    @Body() body: unknown, @Headers('idempotency-key') key: unknown,
    @Headers('x-correlation-id') id: string | undefined, @Res() res: Response,
  ) {
    const outcome = await this.processor.submit(command(body, key), context(id));
    const status = outcome.result.status;
    res.status(status === 'REJECTED' ? 422 : status === 'FAILED' ? 503 : status === 'PROCESSED' ? 200 : 202)
      .json({ ...outcome.result, idempotentReplay: outcome.replay });
  }

  @Get('wallets/:walletId')
  async wallet(@Param('walletId') id: string) {
    const wallet = await loadWallet(database, uuid(id, 'walletId'));
    if (!wallet) throw notFound();
    return walletResponse(wallet);
  }

  @Get('wallets/:walletId/ledger')
  async ledger(@Param('walletId') value: string, @Query('cursor') rawCursor?: string, @Query('limit') rawLimit?: string) {
    const id = uuid(value, 'walletId');
    if (!await loadWallet(database, id)) throw notFound();
    const limit = rawLimit === undefined ? 50 : Number(rawLimit);
    if (!Number.isInteger(limit) || limit < 1 || limit > 100 || (rawLimit !== undefined && !/^\d+$/.test(rawLimit))) throw new InputError('limit inválido');
    let cursor: string | null = null;
    if (rawCursor !== undefined) {
      if (!/^[\w-]{1,100}$/.test(rawCursor)) throw new InputError('cursor inválido');
      const decoded = Buffer.from(rawCursor, 'base64url').toString('utf8');
      const [version, walletId, position, ...extra] = decoded.split(':');
      if (extra.length || version !== '1' || walletId !== id || !/^\d{1,19}$/.test(position ?? '') || BigInt(position) > 9223372036854775807n) throw new InputError('cursor inválido');
      cursor = position;
    }
    const entries = await rows<{
      id: string; transaction_id: string; position: string; direction: Direction; amount: string; currency: string;
      balance_before: string; balance_after: string; created_at: Date;
    }>(database, 'SELECT * FROM wallet_ledger WHERE wallet_id=$1 AND ($2::bigint IS NULL OR position < $2) ORDER BY position DESC LIMIT $3',
    [id, cursor, limit + 1]);
    return {
      items: entries.slice(0, limit).map(row => ({
        id: row.id, transactionId: row.transaction_id, direction: row.direction, money: { amount: row.amount, currency: row.currency },
        balanceBefore: { amount: row.balance_before, currency: row.currency }, balanceAfter: { amount: row.balance_after, currency: row.currency }, createdAt: row.created_at,
      })),
      nextCursor: entries.length > limit ? Buffer.from('1:' + id + ':' + entries[limit - 1].position).toString('base64url') : null,
    };
  }

  @Get('wagering/transactions/:transactionId')
  async transaction(@Param('transactionId') id: string) {
    const [row] = await rows<TransactionRow>(database, 'SELECT * FROM wager_transactions WHERE id=$1', [uuid(id, 'transactionId')]);
    if (!row) throw notFound();
    return view(row);
  }

  @Get('providers/:providerId/wagering/transactions/:externalTransactionId')
  async providerTransaction(@Param('providerId') provider: string, @Param('externalTransactionId') external: string) {
    const [row] = await rows<TransactionRow>(database, 'SELECT * FROM wager_transactions WHERE provider_id=$1 AND external_id=$2',
      [text(provider, 'providerId'), text(external, 'externalTransactionId')]);
    if (!row) throw notFound();
    return view(row);
  }

  @Post('wallets/:walletId/reconciliation')
  async reconciliation(@Param('walletId') id: string, @Headers('x-correlation-id') traceId: string | undefined, @Res() res: Response) {
    const ctx = context(traceId);
    const report = await atomic(async db => {
      const wallet = await loadWallet(db, uuid(id, 'walletId'), true);
      if (!wallet) throw notFound();
      const [reconstructed] = await rows<{ net: string; count: string }>(db,
        "SELECT COALESCE(SUM(CASE WHEN direction='DEBIT' THEN -amount ELSE amount END),0)::text AS net, COUNT(*)::text AS count FROM wallet_ledger WHERE wallet_id=$1", [wallet.id]);
      const calculated = Money.from({ amount: reconstructed.net, currency: wallet.currency }, true);
      const difference = wallet.balance.subtract(calculated);
      return {
        walletId: wallet.id, storedBalance: wallet.balance.toJSON(), calculatedBalance: calculated.toJSON(),
        difference: difference.toJSON(), consistent: difference.isZero(), checkedEntries: Number(reconstructed.count),
      };
    });
    if (!report.consistent) {
      divergence.inc();
      log('warn', 'reconciliation_divergence', ctx, { walletId: report.walletId });
    }
    res.status(200).json(report);
  }
}

@Controller()
class OperationalApi {
  @Get('health/live')
  live() { return { status: 'ok' }; }

  @Get('health/ready')
  async ready(@Res() res: Response) {
    const checks = await Promise.allSettled([
      database.query('SELECT 1'), Promise.all([queueUrl(queueNames.input), queueUrl(queueNames.events), queueUrl(queueNames.dead)]),
    ]);
    const [postgres, sqs] = checks.map(check => check.status === 'fulfilled');
    res.status(postgres && sqs ? 200 : 503).json({ postgres, sqs });
  }

  @Get('metrics')
  @Header('Content-Type', registry.contentType)
  metrics() { return registry.metrics(); }
}

@Catch()
export class ApiErrorFilter implements ExceptionFilter {
  catch(error: unknown, host: ArgumentsHost) {
    const res = host.switchToHttp().getResponse<Response>();
    if (error instanceof InputError) return res.status(400).json({ code: 'INVALID_PAYLOAD', message: error.message });
    if (error instanceof Conflict) return res.status(409).json({ code: error.code });
    if (error instanceof NotFound) return res.status(404).json({ code: error.message });
    if (error instanceof HttpException) return res.status(error.getStatus()).json({ code: 'HTTP_' + error.getStatus() });
    const code = postgresCode(error);
    const transient = code && /^(08|53|57P|55P03|40P01|40001|57014|ECONN|ETIMEDOUT|EPIPE|ENOTFOUND|EAI_AGAIN)/.test(code)
      || error instanceof Error && /timeout|connection terminated/i.test(error.message);
    log('error', 'http_failure', undefined, { code });
    if (transient) {
      res.setHeader('Retry-After', '2');
      return res.status(503).json({ code: 'TEMPORARY_INFRASTRUCTURE_FAILURE' });
    }
    return res.status(500).json({ code: 'INTERNAL_ERROR' });
  }
}

@Module({ controllers: [FinancialApi, OperationalApi], providers: [Processor, ProviderIdentityGuard] })
export class ApiModule {}
