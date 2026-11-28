import { DataSource, type MigrationInterface, type QueryRunner } from 'typeorm';

class InitialSchema1760000000000 implements MigrationInterface {
  async up(db: QueryRunner) {
    await db.query(`
      CREATE TABLE wallets (
        id uuid PRIMARY KEY, player_id uuid NOT NULL, currency text NOT NULL CHECK (currency ~ '^[A-Z]{3}$'),
        balance numeric(38,2) NOT NULL CHECK (balance >= 0 AND balance <> 'NaN'::numeric),
        version integer NOT NULL DEFAULT 1 CHECK (version >= 1),
        created_at timestamptz NOT NULL, updated_at timestamptz NOT NULL,
        CONSTRAINT wallet_player_currency UNIQUE(player_id,currency),
        UNIQUE(id,currency)
      );
      CREATE TABLE wager_transactions (
        id uuid PRIMARY KEY, provider_id text NOT NULL, external_id text NOT NULL,
        idempotency_key text NOT NULL UNIQUE, payload_hash text NOT NULL,
        wallet_id uuid NOT NULL REFERENCES wallets(id), player_id uuid NOT NULL,
        round_id text NOT NULL, game_id text NOT NULL,
        kind text NOT NULL CHECK (kind IN ('OPENING','BET','WIN','LOSS','REFUND','ROLLBACK')),
        amount numeric(38,2) NOT NULL CHECK (amount <> 'NaN'::numeric AND amount >= 0),
        currency text NOT NULL CHECK (currency ~ '^[A-Z]{3}$'), reference_external_id text,
        reference_id uuid REFERENCES wager_transactions(id),
        status text NOT NULL CHECK (status IN ('PENDING','PENDING_REFERENCE','PROCESSED','REJECTED','FAILED')),
        failure_code text, processed_at timestamptz, created_at timestamptz NOT NULL,
        result jsonb, context jsonb NOT NULL, reference_attempts integer NOT NULL DEFAULT 0,
        reference_due_at timestamptz,
        UNIQUE(provider_id,external_id),
        UNIQUE(id,wallet_id,currency),
        CHECK (kind = 'LOSS' OR amount > 0),
        CHECK ((kind = 'OPENING') = (provider_id = '__internal__')),
        CHECK (kind NOT IN ('REFUND','ROLLBACK') OR reference_external_id IS NOT NULL),
        CHECK (status <> 'PROCESSED' OR (kind NOT IN ('REFUND','ROLLBACK') OR reference_id IS NOT NULL)),
        CHECK ((status = 'PENDING_REFERENCE') = (reference_due_at IS NOT NULL)),
        CHECK ((status IN ('REJECTED','FAILED')) = (failure_code IS NOT NULL)),
        CHECK ((status IN ('PROCESSED','REJECTED','FAILED')) = (processed_at IS NOT NULL))
      );
      CREATE UNIQUE INDEX wager_reversed_once ON wager_transactions(reference_id,kind)
        WHERE status = 'PROCESSED' AND kind IN ('REFUND','ROLLBACK');
      CREATE INDEX wager_due ON wager_transactions(reference_due_at,id) WHERE status = 'PENDING_REFERENCE';
      CREATE TABLE wallet_ledger (
        position bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY, id uuid NOT NULL UNIQUE,
        wallet_id uuid NOT NULL, transaction_id uuid NOT NULL, currency text NOT NULL,
        direction text NOT NULL CHECK (direction IN ('DEBIT','CREDIT')),
        amount numeric(38,2) NOT NULL CHECK (amount > 0 AND amount <> 'NaN'::numeric),
        balance_before numeric(38,2) NOT NULL CHECK (balance_before >= 0 AND balance_before <> 'NaN'::numeric),
        balance_after numeric(38,2) NOT NULL CHECK (balance_after >= 0 AND balance_after <> 'NaN'::numeric),
        created_at timestamptz NOT NULL, UNIQUE(wallet_id,transaction_id),
        FOREIGN KEY (wallet_id,currency) REFERENCES wallets(id,currency),
        FOREIGN KEY (transaction_id,wallet_id,currency) REFERENCES wager_transactions(id,wallet_id,currency),
        CHECK (balance_after = balance_before + CASE WHEN direction='DEBIT' THEN -amount ELSE amount END)
      );
      CREATE INDEX ledger_wallet_position ON wallet_ledger(wallet_id,position DESC);
      CREATE FUNCTION forbid_ledger_mutation() RETURNS trigger LANGUAGE plpgsql AS $$
      BEGIN RAISE EXCEPTION 'Ledger is append-only' USING ERRCODE = '23000'; END;
      $$;
      CREATE TRIGGER ledger_no_change BEFORE UPDATE OR DELETE ON wallet_ledger
        FOR EACH ROW EXECUTE FUNCTION forbid_ledger_mutation();
      CREATE TRIGGER ledger_no_truncate BEFORE TRUNCATE ON wallet_ledger
        FOR EACH STATEMENT EXECUTE FUNCTION forbid_ledger_mutation();
      CREATE FUNCTION forbid_terminal_mutation() RETURNS trigger LANGUAGE plpgsql AS $$
      BEGIN
        IF OLD.status IN ('PROCESSED','REJECTED','FAILED') THEN
          RAISE EXCEPTION 'Transaction is terminal' USING ERRCODE = '23000';
        END IF;
        RETURN NEW;
      END;
      $$;
      CREATE TRIGGER wager_terminal BEFORE UPDATE ON wager_transactions
        FOR EACH ROW EXECUTE FUNCTION forbid_terminal_mutation();
      CREATE TABLE inbox (
        consumer_name text NOT NULL, message_id text NOT NULL, payload_hash text NOT NULL,
        received_at timestamptz NOT NULL, processed_at timestamptz,
        PRIMARY KEY(consumer_name,message_id)
      );
      CREATE TABLE outbox (
        event_id uuid PRIMARY KEY, aggregate_id uuid NOT NULL, event_type text NOT NULL,
        payload jsonb NOT NULL, occurred_at timestamptz NOT NULL, published_at timestamptz,
        attempts integer NOT NULL DEFAULT 0 CHECK (attempts >= 0), next_attempt_at timestamptz NOT NULL
      );
      CREATE INDEX outbox_due ON outbox(next_attempt_at,event_id) WHERE published_at IS NULL;
    `);
  }
  async down(db: QueryRunner) {
    await db.query(`
      DROP TABLE outbox, inbox, wallet_ledger, wager_transactions, wallets;
      DROP FUNCTION forbid_ledger_mutation(), forbid_terminal_mutation();
    `);
  }
}
class LedgerConsistency1760000000001 implements MigrationInterface {
  async up(db: QueryRunner) {
    await db.query(`
      CREATE FUNCTION check_ledger_chain() RETURNS trigger LANGUAGE plpgsql AS $$
      DECLARE last_balance numeric;
      BEGIN
        PERFORM 1 FROM wallets WHERE id=NEW.wallet_id FOR UPDATE;
        SELECT balance_after INTO last_balance FROM wallet_ledger
          WHERE wallet_id=NEW.wallet_id ORDER BY position DESC LIMIT 1;
        IF NEW.balance_before <> COALESCE(last_balance, 0) THEN
          RAISE EXCEPTION 'Ledger balance chain broken' USING ERRCODE = '23514';
        END IF;
        RETURN NEW;
      END;
      $$;
      CREATE TRIGGER ledger_chain BEFORE INSERT ON wallet_ledger
        FOR EACH ROW EXECUTE FUNCTION check_ledger_chain();

      CREATE FUNCTION check_wallet_ledger_head() RETURNS trigger LANGUAGE plpgsql AS $$
      DECLARE target uuid;
      DECLARE stored numeric;
      DECLARE last_balance numeric;
      BEGIN
        IF TG_TABLE_NAME='wallets' THEN target := NEW.id; ELSE target := NEW.wallet_id; END IF;
        SELECT balance INTO stored FROM wallets WHERE id=target;
        SELECT balance_after INTO last_balance FROM wallet_ledger
          WHERE wallet_id=target ORDER BY position DESC LIMIT 1;
        IF stored IS DISTINCT FROM COALESCE(last_balance, 0) THEN
          RAISE EXCEPTION 'Wallet balance and ledger head differ' USING ERRCODE = '23514';
        END IF;
        RETURN NULL;
      END;
      $$;
      CREATE CONSTRAINT TRIGGER wallet_ledger_head AFTER INSERT OR UPDATE ON wallets
        DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION check_wallet_ledger_head();
      CREATE CONSTRAINT TRIGGER ledger_wallet_head AFTER INSERT ON wallet_ledger
        DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION check_wallet_ledger_head();

      CREATE FUNCTION check_transaction_ledger() RETURNS trigger LANGUAGE plpgsql AS $$
      DECLARE transaction_key uuid;
      DECLARE op wager_transactions%ROWTYPE;
      DECLARE entry wallet_ledger%ROWTYPE;
      BEGIN
        IF TG_TABLE_NAME='wager_transactions' THEN transaction_key := NEW.id; ELSE transaction_key := NEW.transaction_id; END IF;
        SELECT * INTO op FROM wager_transactions WHERE id=transaction_key;
        SELECT * INTO entry FROM wallet_ledger WHERE wallet_id=op.wallet_id AND transaction_id=transaction_key;
        IF op.status='PROCESSED' AND op.kind<>'LOSS' THEN
          IF entry.id IS NULL OR entry.amount <> op.amount THEN
            RAISE EXCEPTION 'Processed transaction requires matching ledger entry' USING ERRCODE = '23514';
          END IF;
        ELSIF entry.id IS NOT NULL THEN
          RAISE EXCEPTION 'Ledger entry requires a processed financial transaction' USING ERRCODE = '23514';
        END IF;
        RETURN NULL;
      END;
      $$;
      CREATE CONSTRAINT TRIGGER transaction_ledger_required AFTER INSERT OR UPDATE ON wager_transactions
        DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION check_transaction_ledger();
      CREATE CONSTRAINT TRIGGER ledger_transaction_required AFTER INSERT ON wallet_ledger
        DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION check_transaction_ledger();
      CREATE TRIGGER wager_terminal_no_delete BEFORE DELETE ON wager_transactions
        FOR EACH ROW WHEN (OLD.status IN ('PROCESSED','REJECTED','FAILED')) EXECUTE FUNCTION forbid_terminal_mutation();
    `);
  }

  async down(db: QueryRunner) {
    await db.query(`
      DROP TRIGGER wager_terminal_no_delete ON wager_transactions;
      DROP TRIGGER ledger_transaction_required ON wallet_ledger;
      DROP TRIGGER transaction_ledger_required ON wager_transactions;
      DROP TRIGGER ledger_wallet_head ON wallet_ledger;
      DROP TRIGGER wallet_ledger_head ON wallets;
      DROP TRIGGER ledger_chain ON wallet_ledger;
      DROP FUNCTION check_transaction_ledger(), check_wallet_ledger_head(), check_ledger_chain();
    `);
  }
}

export const database = new DataSource({
  type: 'postgres', url: process.env.DATABASE_URL ?? 'postgres://wager:wager@127.0.0.1:5432/wager',
  migrations: [InitialSchema1760000000000, LedgerConsistency1760000000001], migrationsTransactionMode: 'all',
  extra: { max: 12, connectionTimeoutMillis: 4000, query_timeout: 10000 },
});
export type Sql = { query(statement: string, parameters?: unknown[]): Promise<unknown> };
export function postgresCode(error: unknown): string | undefined {
  return error && typeof error === 'object' && 'code' in error ? String(error.code) : undefined;
}
export async function atomic<T>(action: (db: Sql) => Promise<T>): Promise<T> {
  const runner = database.createQueryRunner();
  try {
    await runner.connect();
    await runner.startTransaction('READ COMMITTED');
    await runner.query("SET LOCAL lock_timeout = '4s'");
    await runner.query("SET LOCAL statement_timeout = '8s'");
    const result = await action(runner);
    await runner.commitTransaction();
    return result;
  } catch (error) {
    if (runner.isTransactionActive) await runner.rollbackTransaction().catch(() => {});
    throw error;
  } finally {
    await runner.release();
  }
}
