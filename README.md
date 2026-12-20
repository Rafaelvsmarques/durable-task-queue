# Durable Task Queue

Fila persistente de tarefas sintéticas com reserva temporária, retentativas e idempotência.

SQLite-backed orchestration sandbox: atomic task claims, lease ownership, bounded retries, expiry recovery, and restart persistence.

## Português

**Problema:** aplicações empresariais precisam de processos reproduzíveis e verificáveis; este laboratório é parte do portfólio de aprendizagem de Rafael Marques, sem dados reais ou alegação de implantação comercial.

**Arquitetura:** FastAPI → DurableQueue → SQLite com transações BEGIN IMMEDIATE. Worker simulado solicita reserva, conclui ou sinaliza falha. Retentativas têm atraso exponencial; não há execução real de tarefas, workers externos ou autenticação.

### Executar localmente

Requer Python 3.12. Use um ambiente virtual e as dependências declaradas.

```sh
python -m venv .venv
# Linux/macOS: source .venv/bin/activate
# Windows PowerShell: .venv\Scripts\Activate.ps1
python -m pip install -r requirements.txt
python -m uvicorn app:app --host 127.0.0.1 --port 8000
```

Abra http://127.0.0.1:8000 para a interface e /docs para Swagger/OpenAPI. Não faça deploy público sem adicionar autenticação, limites de requisição, segurança operacional e validação específica. Todos os casos são sintéticos.

### Testes

```sh
python -m unittest discover -s tests -v
# Opcional: Node.js 22+ para regressões da interface
node --test tests/ui.test.mjs
```

A suíte cobre persistência, reserva concorrente, idempotência, expiração, retentativas, validação de entradas e API HTTP via TestClient.

## English

FastAPI calls a SQLite queue through atomic transactions; simulated workers claim and acknowledge jobs. At-least-once-style recovery is possible, not exactly-once processing. Single local database only; no distributed guarantees.

Run the commands above; API endpoints: POST /api/jobs (title, key, max_attempts); POST /api/claim (worker, lease_seconds); POST /api/jobs/{id}/finish (token, succeeded); GET /api/jobs.

Reference: [Durable Task Queue technical context](https://www.sqlite.org/lang_transaction.html).

## Transparência / Attribution

Código e documentação produzidos com assistência de IA e validação automatizada. Protótipo educacional original, não produto de produção ou evidência de autoria independente; uso somente com dados sintéticos. [Security notes](SECURITY.md).


## Comportamento de reservas

Uma reserva vencida pode ser retomada por outro worker, se ainda houver tentativas disponíveis. O relógio é consultado depois da aquisição da transação de escrita, impedindo que uma conclusão atrasada use um horário anterior à espera pelo SQLite. Consultas e repetição idempotente não expõem o token da reserva ativa. Essas regras são locais; não garantem execução única em sistemas distribuídos.
