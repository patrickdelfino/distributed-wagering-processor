# Distributed Wagering Processor

Serviço do desafio técnico da Jungle Gaming. Recebe operações por HTTP e SQS FIFO, atualiza saldo e ledger no PostgreSQL e publica eventos por transactional outbox.

- [ARCHITECTURE.md](ARCHITECTURE.md) documenta as decisões, garantias e limitações.

## Como rodar

Pré-requisito para esse caminho: Docker com Compose v2. Na raiz do projeto:

```bash
docker compose up --build -d --scale app=3
docker compose ps
docker compose logs -f app
```

O Compose sobe PostgreSQL 17 e MiniStack, aplica as migrations e provisiona as três filas antes de iniciar a aplicação. As réplicas recebem portas locais entre 3000 e 3002. Use `docker compose port --index 1 app 3000` para ver a porta da primeira réplica. Na máquina, acesse `GET /health/ready` na porta retornada. Use `docker compose down` para parar os serviços. Os volumes persistem.

## Demonstração HTTP

Exemplo para Bash com Bun, `curl` e `jq`. No PowerShell, use `curl.exe` ou `Invoke-RestMethod`, ou rode o bloco no Git Bash/WSL. Ajuste `BASE` para a porta da primeira réplica.

```bash
BASE=http://127.0.0.1:3000
PLAYER=$(bun -e 'console.log(crypto.randomUUID())')
WALLET=$(curl -fsS "$BASE/wallets" -H 'Content-Type: application/json' \
  -d "{\"playerId\":\"$PLAYER\",\"initialBalance\":{\"amount\":\"100.00\",\"currency\":\"BRL\"}}" | jq -r '.id')
EXTERNAL=$(bun -e 'console.log(crypto.randomUUID())')

PAYLOAD=$(jq -nc --arg wallet "$WALLET" --arg player "$PLAYER" --arg external "$EXTERNAL" \
  '{providerId:"provider-a",externalTransactionId:$external,playerId:$player,walletId:$wallet,roundId:"round-1",gameId:"game-1",kind:"BET",money:{amount:"80.00",currency:"BRL"}}')

for attempt in 1 2; do
  curl -fsS "$BASE/wagering/transactions" -H 'Content-Type: application/json' \
    -H "Idempotency-Key: provider-a:$EXTERNAL" -d "$PAYLOAD" | jq .
done

curl -fsS "$BASE/wallets/$WALLET/ledger?limit=10" | jq .
curl -fsS -X POST "$BASE/wallets/$WALLET/reconciliation" | jq .
```

O primeiro POST retorna `PROCESSED` e saldo `20.00`. O segundo retorna o mesmo ID e saldo, com `idempotentReplay: true`. A reconciliação mostra que o crédito inicial de `100.00` e o débito de `80.00` justificam os `20.00` atuais.

### Endpoints

| Método | Caminho | Uso |
|---|---|---|
| POST | `/wallets` | Abre carteira e registra crédito de abertura, quando houver |
| GET | `/wallets/:walletId` | Consulta saldo e versão atuais |
| GET | `/wallets/:walletId/ledger?limit=50&cursor=...` | Lista lançamentos, do mais recente ao mais antigo |
| POST | `/wagering/transactions` | Submete operação com `Idempotency-Key` |
| GET | `/wagering/transactions/:transactionId` | Consulta por ID interno |
| GET | `/providers/:providerId/wagering/transactions/:externalTransactionId` | Consulta pelo identificador do provedor |
| POST | `/wallets/:walletId/reconciliation` | Compara saldo armazenado e reconstruído |
| GET | `/health/live`, `/health/ready`, `/metrics` | Liveness, readiness e métricas Prometheus |

A API retorna 201 (criação), 200 (processada ou consulta), 202 (pendente), 400 (contrato inválido), 404 (recurso inexistente), 409 (conflito) e 422 (rejeição de negócio persistida). 503 com `TEMPORARY_INFRASTRUCTURE_FAILURE` admite retry com a mesma chave. 503 com `status: FAILED` identifica falha terminal já persistida. O campo `failureCode` explica a decisão de domínio.

## Testes

```bash
bun install --frozen-lockfile
bun run typecheck
bun run test:unit

# Projeto Compose isolado da API usada na demonstração.
docker compose -p wager-check run --build --rm test
docker compose -p wager-check down
```

A suíte de integração lança três processos Bun/NestJS, workers em processos separados e usa PostgreSQL e MiniStack conectados de verdade. Testa duplicação, concorrência, isolamento entre carteiras, referências fora de ordem, restrições SQL, falha atômica, retry, DLQ, crash e publicação por workers concorrentes. Usa um banco e filas dedicados ao teste. Execute a suíte sem o serviço `app` no mesmo projeto Compose, pois ele disputaria as mensagens com a suíte.

Se PostgreSQL e MiniStack já estiverem executando localmente, rode `bun run test:integration` com `DATABASE_URL` e `SQS_ENDPOINT` apontando para as dependências de teste, sem instâncias externas processando as filas. As migrations são aplicadas pela suíte. O comando `bun run migrate:down` reverte a última migration. Execute a reversão somente em banco de desenvolvimento ou teste.

### Variáveis

| Variável | Default local |
|---|---|
| `DATABASE_URL` | `postgres://wager:wager@127.0.0.1:5432/wager` |
| `SQS_ENDPOINT` | `http://127.0.0.1:4566` |
| `PORT` | `3000` |
| `WORKERS` | Workers ligados. `off` serve para controlar cenários nos testes |

Para desenvolvimento local por Bun, inicialize banco e emulador, rode `bun run migrate`, `bun src/create-queues.ts` e `bun start`.

Use Bun **1.3.2**, a mesma versão do Dockerfile, e instale as dependências com `bun install --frozen-lockfile` antes desses comandos. O MiniStack é fixado no Dockerfile próprio. As credenciais `wager/wager` e `test/test` são exclusivas do ambiente local do desafio.

## Reprodução dos cenários

Depois da demonstração HTTP, envie novamente o payload alterando `money.amount` e mantendo a chave: o retorno deve ser 409 (`IDEMPOTENCY_PAYLOAD_MISMATCH`). Para disputar saldo, crie outra carteira de 100.00 e envie simultaneamente duas apostas de 80.00 com IDs externos e chaves diferentes: uma processa, outra retorna 422 e o saldo termina em 20.00.

Para enviar pelo SQS, use a fila `wager-transactions.fifo`, `MessageGroupId` igual ao ID da carteira e um `MessageDeduplicationId` novo para cada envio de transporte. O corpo tem este formato; substitua os UUIDs e a data por valores da demonstração:

```json
{
  "messageId": "UUID-DA-MENSAGEM",
  "occurredAt": "2026-11-28T12:00:00.000Z",
  "type": "WagerTransactionRequested",
  "data": {
    "idempotencyKey": "provider-a:bet-sqs-1",
    "providerId": "provider-a",
    "externalTransactionId": "bet-sqs-1",
    "playerId": "UUID-DO-JOGADOR",
    "walletId": "UUID-DA-CARTEIRA",
    "roundId": "round-1",
    "gameId": "game-1",
    "kind": "BET",
    "money": { "amount": "10.00", "currency": "BRL" }
  }
}
```

Para enviar usando as variáveis da demonstração HTTP e o cliente SQS já instalado no contêiner:

```bash
MESSAGE=$(jq -nc --argjson data "$PAYLOAD" --arg at "$(date -u +%FT%TZ)" \
  '{messageId:($data.externalTransactionId+"-message"),occurredAt:$at,type:"WagerTransactionRequested",
    data:($data | .externalTransactionId += "-sqs" | .money.amount = "10.00" |
      .idempotencyKey = (.providerId+":"+.externalTransactionId))}')
docker compose exec -T --index 1 app bun -e '
  import { SendMessageCommand } from "@aws-sdk/client-sqs";
  import { queueNames, queueUrl, sqs } from "./src/queues.ts";
  const body = process.argv[1];
  const envelope = JSON.parse(body);
  try {
    await sqs.send(new SendMessageCommand({
      QueueUrl: await queueUrl(queueNames.input), MessageBody: body,
      MessageGroupId: envelope.data.walletId, MessageDeduplicationId: crypto.randomUUID()
    }));
  } finally { sqs.destroy(); }
' "$MESSAGE"
curl -fsS "$BASE/providers/provider-a/wagering/transactions/$EXTERNAL-sqs" | jq .
curl -fsS -X POST "$BASE/wallets/$WALLET/reconciliation" | jq .
```

O processamento é assíncrono; consulte novamente se a transação ainda não existir. Depois dessa aposta, o saldo esperado é 10.00. Reenvie o mesmo comando com outro ID de mensagem e outro ID de deduplicação do SQS: o ledger deve continuar com um único débito para a aposta. A integração automatiza esse fluxo e os cenários de crash, retry, DLQ e publishers concorrentes; rode-a no Compose/Linux para reproduzir também `SIGKILL` e o código de saída 137 esperado pelo teste.

## Validação desta preparação — 28/11/2026

Os resultados desta execução são registrados abaixo separadamente da validação anterior informada (17 testes aprovados com PostgreSQL 17 e MiniStack locais). A execução anterior não comprova a execução do Compose.

| Checagem | Resultado nesta execução |
|---|---|
| Instalação congelada | Bun 1.3.2 sofreu panic interno no Windows em `bun install --frozen-lockfile`, inclusive com cache local. Dependências instaladas via `npm install --ignore-scripts --package-lock=false`; esta alternativa não valida o `bun.lock`. |
| Typecheck | Aprovado: `node node_modules/typescript/bin/tsc --noEmit`, TypeScript 5.9.3. O wrapper `bun run typecheck` falhou por restrição de leitura de diretório do ambiente. |
| Unitários | Aprovados: `bun test test/domain.test.ts`, Bun 1.3.2; 6 testes, 38 verificações, 0 falhas. O runtime também emitiu aviso EPERM ao ler o diretório de usuário; saída 0. |
| Integração | Tentada: `bun test test/integration.test.ts`; bloqueada por `ECONNREFUSED 127.0.0.1:5432` na preparação. 0 testes aprovados, 2 falhas de hooks (conexão e encerramento sem conexão inicializada). Cenários de integração não executados. |
| Compose | Não executado: Docker indisponível; WSL retornou acesso negado. Build, inicialização e integração via Compose permanecem pendentes. |

Os comandos de demonstração acima foram revisados estaticamente, sem execução ponta a ponta neste ambiente. O npm informou 25 vulnerabilidades na árvore instalada como alternativa; a avaliação e atualização dessas dependências permanecem pendentes. As versões originais do projeto foram preservadas.
