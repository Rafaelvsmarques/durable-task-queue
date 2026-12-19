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
```

Verificação local: 11 testes Python aprovados, incluindo contrato HTTP via TestClient. Dependências instaladas no ambiente de validação: FastAPI 0.141.1, Pydantic 2.13.4, httpx 0.28.1. O cliente de teste apresentou aviso de depreciação; não houve falhas. CI configurada para repetir os testes, não pressupõe aprovação até aparecer uma execução real.

## English

FastAPI calls a SQLite queue through atomic transactions; simulated workers claim and acknowledge jobs. At-least-once-style recovery is possible, not exactly-once processing. Single local database only; no distributed guarantees.

Run the commands above; API endpoints: POST /api/jobs (title, key, max_attempts); POST /api/claim (worker, lease_seconds); POST /api/jobs/{id}/finish (token, succeeded); GET /api/jobs.

Reference: [Durable Task Queue technical context](https://www.sqlite.org/lang_transaction.html).

## Transparência / Attribution

Código e documentação produzidos com assistência de IA e validação automatizada. Protótipo educacional original, não produto de produção ou evidência de autoria independente; uso somente com dados sintéticos. [Security notes](SECURITY.md).


## Revisão incremental V5 — 19/12/2026

A repetição idempotente não revela mais o token de uma reserva ativa na camada Python; reservas vencidas são recuperadas antes da repetição. Trabalhador e resultado inválidos são rejeitados. Regressões incluídas: 14 testes locais aprovados. A revisão é técnica e parcial; não representa certificação, auditoria de segurança integral ou autoria exclusivamente humana.
