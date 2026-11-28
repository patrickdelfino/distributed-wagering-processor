# Arquitetura

## Como os componentes se conectam

```mermaid
flowchart TD
  HTTP["API HTTP"]
  SQS["Fila de entrada"]
  P["Processor e domínio"]
  DB["PostgreSQL"]
  PUB["Publisher"]
  EVENTS["Fila de eventos"]
  HTTP --> P
  SQS --> P
  P --> DB
  DB --> PUB
  PUB --> EVENTS
```

O controlador NestJS e o consumidor SQS compartilham `Processor.submit`. `contracts.ts` valida e normaliza mensagens antes de formar o comando. `domain.ts` encapsula dinheiro, saldo, estados e lançamentos sem depender de NestJS, TypeORM ou SQS. `store.ts` traduz linhas SQL para objetos de domínio e persiste o ledger e a outbox. `workers.ts` contém as rotinas de entrada, publicação e medição.

## Precisão monetária e ledger

- A API recebe string decimal como `"25.00"`. O domínio armazena `2500n` centavos em um `bigint`, faz a aritmética sobre inteiros e serializa como string fixa de duas casas. Valores com mais de duas casas são rejeitados na fronteira de entrada. `"25"`, `"25.0"` e `"25.00"` representam o mesmo valor.
- O mapeamento grava a string em `numeric(38,2)` e recebe o decimal de volta como string pelo driver `pg`. As colunas de moeda são separadas. O modelo consegue representar e comparar moedas, com rejeição de operações entre moedas diferentes. HTTP e SQS aceitam somente BRL neste desafio.
- `OPENING` é interno ao provedor reservado `__internal__` e só existe para abertura positiva. A carteira nasce na versão 1 com saldo e lançamento confirmados juntos. Depois, cada movimentação aplicada incrementa a versão. `LOSS` registra o resultado com valor informativo e preserva saldo e versão.
- O ledger guarda direção, valor, saldo anterior e saldo posterior. Constraints impõem aritmética, positividade do lançamento, saldo não negativo e um lançamento por transação e carteira. Triggers bloqueiam atualização, exclusão e truncate, encadeiam o saldo anterior e verificam no commit que o saldo materializado corresponde ao último lançamento. A transação processada com efeito financeiro exige lançamento de mesmo valor. `LOSS` e estados sem efeito não aceitam lançamento.
- A reconciliação adquire o mesmo lock usado pelos escritores e soma todos os lançamentos com sinal. Retorna a diferença `saldo armazenado − saldo calculado`. Uma divergência gera resposta, log JSON e contador, sem corrigir saldo.
- O cursor usa a posição crescente do ledger, com escopo da carteira. Como escritores da mesma carteira são serializados, a navegação por `position < cursor` mantém as páginas estáveis diante de novos lançamentos.

## Transação SQL e concorrência

TypeORM gerencia pool, DataSource, migrations versionadas e QueryRunner. O caminho financeiro usa SQL parametrizado com mapeamento explícito em vez de rastreamento de entidades pelo ORM. Isso deixa visíveis o lock pessimista, a ordem das escritas, as constraints e o `SKIP LOCKED`. `atomic()` usa a mesma conexão para executar cada operação e retorna após `commitTransaction()`.

1. Se veio do SQS, registra a inbox e bloqueia a linha da mensagem. Verifica se a chave de negócio já existe.
2. Para uma operação nova, carrega a carteira com `SELECT ... FOR UPDATE` em `READ COMMITTED`. As instâncias disputam a mesma linha do PostgreSQL, independentemente do processo e da origem da mensagem.
3. Insere a transação com `ON CONFLICT DO NOTHING`. A constraint continua sendo o árbitro final se duas requisições chegarem ao mesmo tempo. Em caso de concorrência, a instrução seguinte já pode ler a transação vencedora confirmada.
4. Decide o resultado a partir do saldo e da referência. Persiste o estado, o snapshot da resposta, o lançamento e a atualização de carteira quando aplicáveis. Registra os eventos na outbox. Marca a inbox como concluída.
5. Confirma tudo junto. O SQS só recebe `DeleteMessage` após o retorno do caso de uso.

Com saldo 100, a primeira aposta de 80 toma a linha e deixa 20. A segunda espera. Quando pega a linha, já observa 20 e termina em `REJECTED`. Carteiras diferentes usam linhas diferentes e progridem em paralelo. O timeout de lock de 4 s limita a espera em carteiras muito disputadas. Erros de timeout ou deadlock geram métrica. O timeout HTTP transitório permite retry com a mesma chave.

## Identidades e idempotência

- A chave de negócio vem do header obrigatório `Idempotency-Key` no HTTP e de `data.idempotencyKey` no SQS. Há unicidade global dessa chave e unicidade independente de `(providerId, externalTransactionId)`.
- O SHA-256 é calculado sobre o JSON com chaves ordenadas recursivamente. Entram provedor, ID externo, IDs de jogador e carteira, rodada, jogo, tipo, referência opcional e dinheiro normalizado. A chave, o ID da mensagem, timestamp, correlação e campos extras são excluídos. UUIDs são convertidos para minúsculas.
- Mesma chave e mesmo hash retornam o último resultado persistido. Se o resultado se tornou terminal, o saldo do instante da decisão fica fixo mesmo após outras movimentações. Enquanto a referência estiver pendente, a resposta é 202. Depois da decisão, replay retorna o estado terminal correspondente. Mesma chave com hash diferente gera `IDEMPOTENCY_PAYLOAD_MISMATCH`. Mesmo ID externo com chave diferente gera `EXTERNAL_TRANSACTION_ALREADY_EXISTS`.
- A inbox é deduplicada por `(consumer_name,message_id)` e compara um segundo hash que inclui a chave e o hash do comando. Assim, um mesmo envelope com dados divergentes vai para a DLQ por `INBOX_PAYLOAD_MISMATCH`. Uma mensagem com ID novo e a mesma aposta reencontra a idempotência de negócio.

## Estados, referências e reversões

| Estado inicial | Transições |
|---|---|
| `PENDING` | `PENDING_REFERENCE`, `PROCESSED`, `REJECTED` ou `FAILED` |
| `PENDING_REFERENCE` | Permanece pendente quando reagendada, ou termina em `PROCESSED`, `REJECTED` ou `FAILED` |
| `PROCESSED`, `REJECTED`, `FAILED` | Nenhuma |

A referência é resolvida pelo provedor e ID externo. Deve pertencer ao mesmo jogador, carteira, moeda e rodada. `WIN` pode vir sem referência. Se houver referência, deve ser uma `BET` processada. `BET` e `LOSS` são independentes. `REFUND` devolve uma `BET` e `ROLLBACK` inverte a direção do lançamento de `BET`, `WIN` ou `REFUND`. A reversão é integral.

O índice parcial impede uma segunda reversão bem-sucedida do mesmo tipo sobre a mesma referência. A decisão de domínio também evita crédito duplicado entre tipos: um `ROLLBACK` e um `REFUND` ativos não podem desfazer a mesma aposta. Se um `ROLLBACK` desfizer o `REFUND`, um `ROLLBACK` sobre a aposta volta a ser possível, observada a unicidade por tipo.

Referências ausentes ou em processamento ficam em `PENDING_REFERENCE`. O worker busca as operações vencidas e revalida o estado depois de adquirir o lock da carteira. São sete verificações agendadas em intervalos de 2, 4, 8, 16, 32, 64 e 128 segundos, aproximadamente 4 min 14 s em condições normais. O prazo acomoda atrasos curtos e evita pendências indefinidas. Quando o limite acaba, a rejeição registra `REFERENCE_NOT_FOUND` e gera evento.

| Código | Situação |
|---|---|
| `INSUFFICIENT_FUNDS` | Aposta sem saldo suficiente |
| `REVERSAL_INSUFFICIENT_FUNDS` | Estorno a débito produziria saldo negativo |
| `WALLET_SCOPE_MISMATCH`, `CURRENCY_MISMATCH` | Jogador ou moeda incompatível com a carteira |
| `REFERENCE_SCOPE_MISMATCH`, `REFERENCE_KIND_INVALID` | Referência fora do escopo ou de tipo incompatível |
| `REFERENCE_NOT_PROCESSED` | Referência em estado terminal sem aplicação |
| `REFERENCE_AMOUNT_MISMATCH` | Valor da reversão difere da referência |
| `REFERENCE_ALREADY_REVERSED` | Movimento já revertido |
| `REFERENCE_NOT_FOUND` | Limite de buscas atingido sem referência processável |
| `BALANCE_LIMIT_EXCEEDED` | Crédito ultrapassaria o limite de `numeric(38,2)` |
| `INFRASTRUCTURE_ATTEMPTS_EXHAUSTED` | Tentativas SQS esgotadas para um comando válido |

Códigos terminais ficam ligados ao ID original. Reenviar a mesma chave consulta o resultado, inclusive após rejeição. Se a intenção comercial for outra, cabe ao provedor submeter uma nova operação com nova identidade.

## SQS, outbox e recuperação

- Filas de entrada e DLQ: `wager-transactions.fifo` e `wager-transactions-dlq.fifo`. A fila de integração é `wager-events.fifo`. O grupo dos eventos é o ID da carteira. A aplicação preserva a correção mesmo com duplicação e referências fora de ordem.
- Uma rejeição de negócio termina o processamento e recebe ack. Um erro transitório devolve a mensagem com visibilidade adiada para retry, até cinco recebimentos. Uma mensagem inválida ou com conflito permanente é encaminhada diretamente para a DLQ. A política de redrive cobre falhas repetidas do consumidor ou do envio à DLQ. No esgotamento de erro de infraestrutura, a aplicação tenta persistir `FAILED` para um comando válido. Se o banco estiver indisponível, a mensagem retida na DLQ serve de registro operacional. Em `SIGTERM`, cada worker para de buscar novas mensagens e conclui o trabalho em andamento ou restaura a visibilidade de uma mensagem recém-recebida.
- O publisher seleciona um evento vencido com `FOR UPDATE SKIP LOCKED`, envia ao broker e marca como publicado. Outros publishers pulam a linha ocupada, sem depender de liderança global. O custo é ocupar uma conexão durante uma chamada SQS com prazo máximo de 6,5 s. O retry é persistido com backoff de até 256 s; o evento continua recuperável enquanto o broker estiver indisponível.
- Se a aplicação cair depois do commit e antes do envio ao broker, o evento continua na outbox. Se cair depois da aceitação pelo SQS e antes de marcar a publicação, pode reenviar o mesmo `eventId`. A deduplicação do SQS tem janela limitada, então consumidores de integração devem deduplicar persistentemente por `eventId`. A saída tem semântica *at-least-once* e não promete ordem estrita de publicação entre eventos da mesma carteira. `walletVersion` permite ao consumidor ordenar ou ignorar snapshots antigos.
- Os eventos usam a classe base `IntegrationEvent` e quatro subclasses concretas. O envelope contém ID, tipo, versão, agregado, correlação, causação quando disponível, horário e dados JSON. `WalletBalanceChanged` só sai quando houver lançamento.

## Operação e limites

`/health/live` verifica o processo. `/health/ready` consulta PostgreSQL e as três filas. `/metrics` expõe contadores de status, duplicatas, retries, DLQ, conflitos de lock, divergências, outbox lag e distribuição de latência. Os contadores são por processo, como no modelo de scrape do Prometheus. Logs JSON incluem as chaves de correlação e IDs disponíveis, sem valores de saldo ou payloads completos.

Autenticação ficou fora do escopo de pontuação. O ponto de extensão é `ProviderIdentityGuard`. Em implantação real, o guard verificaria tokens OIDC de um IdP externo, associaria as claims ao provedor e autorizaria o acesso à carteira. O broker é um canal interno; a operação ainda passa pelas mesmas validações de identidade e escopo do domínio. O Compose expõe a API de demonstração apenas no loopback e usa credenciais locais.

A solução usa ledger de entrada única por carteira. A outbox e o ledger não têm política de arquivamento. O emulador é para desenvolvimento, e o comportamento de recuperação do broker em ambiente real dependeria da infraestrutura de produção. Teste de carga e dashboards ficaram fora do escopo.

## Referências

- Bloqueio de linhas e seleção com `SKIP LOCKED`. [PostgreSQL](https://www.postgresql.org/docs/17/sql-select.html)
- Transações explícitas com `QueryRunner`. [TypeORM](https://typeorm.io/docs/advanced-topics/transactions/)
- Visibilidade, exclusão e reentrega das mensagens. [AWS SQS](https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/sqs-visibility-timeout.html)
- Uso local do emulador SQS. [MiniStack](https://github.com/ministackorg/ministack)
