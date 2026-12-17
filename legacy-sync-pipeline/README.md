# Legacy Sync Pipeline - FDE (Full Data Engineer) Demo

Demonstração de habilidades de **Full Data Engineer** com um pipeline de sincronização de dados legado que trata problemas reais de qualidade de dados, resiliência e reconciliação.

## 🎯 Objetivos

- **Geração de dados sujos**: CSV com problemas reais (encoding misto, datas inconsistentes, formatos telefônicos variados)
- **Validação e normalização**: Pydantic para transformar dados brutos em dados confiáveis
- **Resiliência**: Exponential backoff, retry automático, idempotência
- **Tratamento de erros**: Dead-Letter Queue para falhas permanentes
- **Reconciliação**: Queries SQL para verificar integridade dos dados sincronizados

## 🏗️ Arquitetura

```
┌─────────────────────────────────────────────────────────┐
│                   LEGACY SYNC PIPELINE                   │
├─────────────────────────────────────────────────────────┤
│                                                           │
│  generate_dirty_data.py                                 │
│  └─> Gera CSV com dados sujos (UTF-8/Latin-1 misto)    │
│                                                           │
│  models.py                                              │
│  ├─> RawRecord (valida dados como strings)             │
│  ├─> NormalizedRecord (aplica transformações)          │
│  └─> ErrorRecord (rastreia falhas)                     │
│                                                           │
│  api_mock.py                                            │
│  └─> MockAPIServer (simula erros reais)               │
│      ├─> 429 Too Many Requests (Retry-After)          │
│      ├─> 502 Bad Gateway (timeout)                     │
│      └─> Duplicatas com idempotência                   │
│                                                           │
│  client.py                                              │
│  └─> ResilientClient (sincroniza com retry)            │
│      ├─> Exponential backoff + jitter                   │
│      ├─> Idempotência via unique keys                   │
│      └─> Dead-Letter Queue para falhas                 │
│                                                           │
│  reconciliation.sql                                     │
│  └─> Queries para verificar integridade dos dados      │
│                                                           │
└─────────────────────────────────────────────────────────┘
```

## 📋 Componentes

### 1. **Data Generation** (`generate_dirty_data.py`)

Gera CSV com problemas reais de qualidade de dados:

```python
# Problemas inclusos:
- Encoding misto (UTF-8 e Latin-1)
- Datas em múltiplos formatos (DD/MM/YYYY e ISO)
- Campos nulos aleatórios
- Telefones sem formatação padrão (SP, números variados)
- Duplicatas de registros
- IDs não-sequenciais
- Nomes com caracteres especiais
```

### 2. **Data Models** (`models.py`)

```python
# RawRecord - Valida dados como recebido (strings)
RawRecord(
    id="123",
    name="João da Silva",
    email="joao@example.com",
    phone="11-9999-9999",
    salary="R$ 5.000,00",
    birth_date="01/01/1990"
)

# NormalizedRecord - Aplica transformações
NormalizedRecord(
    id=123,
    name="João da Silva",
    email="joao@example.com",
    phone="11999999999",  # Apenas dígitos
    salary=5000.00,  # Float convertido
    birth_date="1990-01-01"  # ISO 8601
)

# ErrorRecord - Rastreia falhas
ErrorRecord(
    id="123",
    email="joao@example.com",
    error="Invalid phone format",
    error_code=400
)
```

### 3. **Mock API Server** (`api_mock.py`)

Simula comportamento real de APIs com problemas:

```python
# Falhas simuladas:
- 429 Too Many Requests com Retry-After header
- 502 Bad Gateway (timeout)
- Idempotência (evita duplicatas)
- Taxa configurável de falha (0-100%)
```

### 4. **Resilient Client** (`client.py`)

Cliente inteligente com tratamento de falhas:

```python
# Estratégias:
✓ Exponential backoff com jitter
✓ Retry automático (configurável)
✓ Idempotência via hash único por record
✓ Dead-Letter Queue para falhas permanentes
✓ Suporte a batches configuráveis
✓ Logging detalhado de cada tentativa
```

### 5. **Reconciliation Queries** (`reconciliation.sql`)

Queries SQL para validar sincronização:

```sql
-- Sumário geral
SELECT success_rate FROM sync_status;

-- Validação de dados normalizados
SELECT * FROM sync_records WHERE email NOT LIKE '%@%.%';

-- Duplicatas detectadas
SELECT email, COUNT(*) FROM sync_records GROUP BY email HAVING COUNT(*) > 1;

-- Dead-Letter Queue analysis
SELECT error_code, COUNT(*) FROM dlq_records GROUP BY error_code;

-- Timeline de sincronização
SELECT DATE(sync_timestamp), COUNT(*) FROM sync_records GROUP BY DATE;
```

## 🚀 Como Executar

### Prerequisitos

```bash
# Python 3.8+
python --version

# Instalar dependências
pip install -r requirements.txt
```

### Executar Pipeline Completo

```bash
# Padrão (100 registros, 10% de falhas)
python main.py

# Customizado
python main.py --records 1000 --failure-rate 0.2 --max-retries 3

# Help
python main.py --help
```

### Executar Testes

```bash
# Todos os testes
pytest test_resilience.py -v

# Teste específico
pytest test_resilience.py::TestResilientClient::test_retry_on_502 -v

# Com cobertura
pytest test_resilience.py --cov=client --cov=models
```

### Executar Reconciliação

```bash
# Conectar ao banco de dados
sqlite3 data/sync.db

# Importar queries
sqlite3 data/sync.db < reconciliation.sql

# Executar query específica
sqlite3 data/sync.db "SELECT * FROM v_sync_status;"
```

## 📊 Exemplo de Execução

```
$ python main.py --records 500 --failure-rate 0.15

======================================================================
🚀 INICIANDO LEGACY SYNC PIPELINE - DEMONSTRAÇÃO FDE
======================================================================

INFO: 🗄️  Configurando banco de dados...
INFO: ✓ Banco de dados configurado

INFO: 📊 Gerando 500 registros com dados sujos...
INFO: ✓ Dados gerados: data/raw.csv

INFO: 🚀 Iniciando servidor API mock (failure_rate=0.15)...
INFO: ✓ Servidor API rodando em http://localhost:8888

INFO: 🔧 Configurando cliente (batch_size=50, max_retries=5)...
INFO: ✓ Cliente configurado

INFO: 🔄 Iniciando sincronização de data/raw.csv...

INFO: ✓ Record id_1 sincronizado com sucesso
INFO: ⚠ 429 Too Many Requests para record id_5. Retry-After: 2s
INFO: ⚠ 502 Bad Gateway para record id_12
INFO:   Aguardando 0.78s antes do retry...
INFO: ✓ Record id_5 sincronizado com sucesso (retry 1)

...

INFO: ✓ Sincronização completa em 45.32s
      - Total: 500
      - Sucesso: 485
      - Falhas permanentes: 15
      - Retries: 23
      - Taxa sucesso: 97.0%

📈 Estatísticas do Servidor API:
  - Registros bem-sucedidos: 485
  - Duplicatas aceitas (idempotência): 2
  - Requests processadas: 510

📋 Dead-Letter Queue (15 registros):
  - ID: id_42
    Email: invalid@example.com
    Erro: Invalid email format
    Tentativas: 5
  
  - ID: id_87
    Email: badphone@example.com
    Erro: Invalid phone format
    Tentativas: 5
  
  ... e mais 13 registros na DLQ

✓ PIPELINE CONCLUÍDO COM SUCESSO
```

## 🧪 Testes

Cobertura completa de cenários de resiliência:

```python
# test_resilience.py

✓ TestIdempotencyKey
  - same_record_same_key
  - different_records_different_keys

✓ TestDeadLetterQueue
  - add_to_dlq
  - get_all_dlq

✓ TestRetryConfig
  - exponential_backoff
  - max_delay_cap
  - jitter_variance

✓ TestResilientClient
  - successful_send
  - retry_on_502
  - no_retry_on_400
  - dlq_on_permanent_failure
  - batch_sync
  - stats_calculation

✓ TestIntegration
  - end_to_end_sync (com servidor real)
```

## 📈 Conceitos Demonstrados

### 1. **Exponential Backoff**
```
Tentativa 1: 1s
Tentativa 2: 2s
Tentativa 3: 4s
Tentativa 4: 8s
Tentativa 5: 16s (capped at max_delay)
```

### 2. **Idempotência**
```python
# Hash único por record
key = hash(id + email + salary + phone)

# Mesmo record = mesma chave
# Duplicatas são aceitas mas não reenviadas
```

### 3. **Dead-Letter Queue**
```json
{
  "timestamp": "2026-12-17T14:30:45.123456",
  "record": {
    "id": "123",
    "email": "invalid@example.com",
    "error": "Invalid email format"
  },
  "attempts": 5,
  "status": "failed_permanently"
}
```

### 4. **Validação com Pydantic**
```python
# Transformações automáticas
"11-9999-9999" → "11999999999"  # Remove formatação
"01/01/1990" → "1990-01-01"      # Converte data
"5.000,00" → 5000.00             # Converte salary
```

## 📁 Estrutura de Arquivos

```
legacy-sync-pipeline/
├── generate_dirty_data.py      # Gera dados sujos
├── models.py                   # Modelos Pydantic
├── api_mock.py                 # API mock com falhas
├── client.py                   # Cliente resiliente
├── main.py                     # Orquestrador do pipeline
├── test_resilience.py          # Testes
├── reconciliation.sql          # Queries de validação
├── requirements.txt            # Dependências
└── data/
    ├── raw.csv                 # CSV com dados sujos
    ├── sync.db                 # DB de rastreamento
    └── dlq.jsonl               # Dead-Letter Queue
```

## 🎓 Lições Aprendidas (FDE Context)

1. **Data Quality**: Sempre esperar dados sujos
2. **Resiliência**: APIs falham, planeje para isso
3. **Idempotência**: Sempre permite reruns seguros
4. **Observabilidade**: Log tudo, rastreie tudo
5. **Reconciliação**: Valide SEMPRE seus dados depois
6. **Dead-Letter Queue**: Nunca perca dados, apenas moveua para reavaliação

## 🔧 Troubleshooting

### Erro: "Address already in use: ('127.0.0.1', 8888)"
```bash
# Matar processo anterior
lsof -ti:8888 | xargs kill -9

# Ou mudar porta em main.py
```

### Erro: "Invalid UTF-8 in CSV"
```bash
# O generate_dirty_data propositalmente cria isso
# Pydantic trata automaticamente

# Se precisar debugar:
file -i data/raw.csv
iconv -f latin1 -t utf-8 data/raw.csv -o data/raw_utf8.csv
```

### DLQ vazia (100% de sucesso - raro!)
```bash
# Reduzir max-retries ou aumentar failure-rate
python main.py --max-retries 2 --failure-rate 0.5
```

## 📞 Próximos Passos

- [ ] Implementar cache de idempotência em Redis
- [ ] Adicionar métricas Prometheus
- [ ] Integração com Kafka para escalabilidade
- [ ] Dashboard Grafana para monitoramento
- [ ] Reprocessamento automático de DLQ

---

**Desenvolvido como demonstração de habilidades FDE (Full Data Engineer)**
