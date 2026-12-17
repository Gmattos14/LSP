-- Queries de Reconciliação para Legacy Sync Pipeline
-- Validam integridade de dados antes/depois da sincronização

-- ============================================================================
-- 1. SUMÁRIO GERAL DE SINCRONIZAÇÃO
-- ============================================================================

-- Stats gerais do pipeline
SELECT
    COUNT(*) as total_records,
    SUM(CASE WHEN status = 'synced' THEN 1 ELSE 0 END) as synced,
    SUM(CASE WHEN status = 'failed' THEN 1 ELSE 0 END) as failed,
    SUM(CASE WHEN status = 'pending' THEN 1 ELSE 0 END) as pending,
    ROUND(
        CAST(SUM(CASE WHEN status = 'synced' THEN 1 ELSE 0 END) AS FLOAT)
        / COUNT(*) * 100, 2
    ) as success_rate_percent
FROM sync_records;


-- ============================================================================
-- 2. VALIDAÇÃO DE DADOS NORMALIZADOS
-- ============================================================================

-- Records com dados inválidos após normalização
SELECT
    id,
    email,
    phone,
    salary,
    birth_date,
    CASE
        WHEN email NOT LIKE '%@%.%' THEN 'Email inválido'
        WHEN phone NOT LIKE '11%' THEN 'Formato phone inválido (esperado 11...)'
        WHEN salary < 0 THEN 'Salary negativo'
        WHEN CAST(birth_date AS DATE) > CURRENT_DATE THEN 'Data nascimento futura'
        ELSE NULL
    END as validation_error
FROM sync_records
WHERE
    email NOT LIKE '%@%.%'
    OR phone NOT LIKE '11%'
    OR salary < 0
    OR CAST(birth_date AS DATE) > CURRENT_DATE;


-- ============================================================================
-- 3. DETECÇÃO DE DUPLICATAS
-- ============================================================================

-- Registros duplicados por email (antes não havia deduplicação)
SELECT
    email,
    COUNT(*) as occurrences,
    GROUP_CONCAT(id) as record_ids,
    GROUP_CONCAT(sync_timestamp) as sync_timestamps
FROM sync_records
GROUP BY email
HAVING COUNT(*) > 1
ORDER BY occurrences DESC;

-- Registros duplicados por telefone
SELECT
    phone,
    COUNT(*) as occurrences,
    GROUP_CONCAT(id) as record_ids,
    GROUP_CONCAT(email) as emails
FROM sync_records
WHERE phone IS NOT NULL
GROUP BY phone
HAVING COUNT(*) > 1
ORDER BY occurrences DESC;


-- ============================================================================
-- 4. DEAD-LETTER QUEUE ANALYSIS
-- ============================================================================

-- Resumo de falhas por tipo de erro
SELECT
    error_code,
    error,
    COUNT(*) as count,
    GROUP_CONCAT(DISTINCT id LIMIT 5) as sample_ids
FROM dlq_records
GROUP BY error_code, error
ORDER BY count DESC;

-- Erros mais frequentes
SELECT
    error_code,
    COUNT(*) as frequency,
    ROUND(
        CAST(COUNT(*) AS FLOAT) / (SELECT COUNT(*) FROM dlq_records) * 100, 2
    ) as percent_of_dlq
FROM dlq_records
GROUP BY error_code
ORDER BY frequency DESC;

-- Records que falharam múltiplas vezes
SELECT
    id,
    email,
    COUNT(*) as retry_attempts,
    error_code,
    error,
    MAX(timestamp) as last_failed
FROM dlq_records
GROUP BY id, email
HAVING COUNT(*) > 1
ORDER BY retry_attempts DESC;


-- ============================================================================
-- 5. COMPARAÇÃO ANTES/DEPOIS
-- ============================================================================

-- Validação de dados: comparar raw vs normalized
SELECT
    COUNT(DISTINCT r.id) as unique_raw_records,
    COUNT(DISTINCT n.id) as unique_normalized_records,
    COUNT(DISTINCT CASE WHEN r.id = n.id THEN r.id END) as matching_ids,
    COUNT(DISTINCT CASE WHEN r.email = n.email THEN r.id END) as matching_emails,
    COUNT(DISTINCT CASE WHEN r.phone LIKE '%' || n.phone || '%' THEN r.id END) as matching_phones
FROM raw_records r
LEFT JOIN sync_records n ON r.id = n.id;

-- Records perdidos (em raw mas não em sync)
SELECT
    r.id,
    r.email,
    r.name,
    'Missing from sync' as issue
FROM raw_records r
LEFT JOIN sync_records s ON r.id = s.id
WHERE s.id IS NULL;


-- ============================================================================
-- 6. TIMELINE DE SINCRONIZAÇÃO
-- ============================================================================

-- Distribuição de sincronizações por hora
SELECT
    DATE(sync_timestamp) as sync_date,
    CAST(STRFTIME('%H', sync_timestamp) AS INTEGER) as hour,
    COUNT(*) as count,
    SUM(CASE WHEN status = 'synced' THEN 1 ELSE 0 END) as successful,
    SUM(CASE WHEN status = 'failed' THEN 1 ELSE 0 END) as failed
FROM sync_records
GROUP BY DATE(sync_timestamp), CAST(STRFTIME('%H', sync_timestamp) AS INTEGER)
ORDER BY sync_date, hour;

-- Registros mais lentos para sincronizar (maior tempo entre tentativas)
SELECT
    id,
    email,
    COUNT(*) as attempts,
    MAX(sync_timestamp) - MIN(sync_timestamp) as duration_minutes,
    status
FROM sync_records
GROUP BY id
HAVING (MAX(sync_timestamp) - MIN(sync_timestamp)) > 5
ORDER BY duration_minutes DESC;


-- ============================================================================
-- 7. IDEMPOTÊNCIA - Verificação de chaves únicas
-- ============================================================================

-- Validar que cada record tem idempotency_key único
SELECT
    idempotency_key,
    COUNT(*) as occurrences,
    GROUP_CONCAT(id) as record_ids,
    GROUP_CONCAT(DISTINCT status) as statuses
FROM sync_records
WHERE idempotency_key IS NOT NULL
GROUP BY idempotency_key
HAVING COUNT(*) > 1;

-- Registros sem idempotency_key (pode indicar erro)
SELECT
    id,
    email,
    sync_timestamp,
    status
FROM sync_records
WHERE idempotency_key IS NULL;


-- ============================================================================
-- 8. RELATÓRIO EXECUTIVO
-- ============================================================================

-- Resumo compacto para executivos
SELECT
    'Total Registros' as metric,
    COUNT(*) as value
FROM raw_records

UNION ALL

SELECT 'Sincronizados com Sucesso', COUNT(*)
FROM sync_records
WHERE status = 'synced'

UNION ALL

SELECT 'Falhados Permanentemente', COUNT(*)
FROM dlq_records

UNION ALL

SELECT 'Taxa de Sucesso (%)',
    ROUND(
        CAST(
            (SELECT COUNT(*) FROM sync_records WHERE status = 'synced')
            AS FLOAT
        ) / (SELECT COUNT(*) FROM raw_records) * 100, 2
    )

UNION ALL

SELECT 'Duplicatas Encontradas',
    COUNT(DISTINCT email) - COUNT(DISTINCT email)
FROM raw_records

UNION ALL

SELECT 'Registros Problemas Validação', COUNT(*)
FROM sync_records
WHERE
    email NOT LIKE '%@%.%'
    OR phone NOT LIKE '11%'
    OR salary < 0;


-- ============================================================================
-- 9. CRIAR VIEWS PARA FÁCIL ACESSO
-- ============================================================================

-- View: Status geral
CREATE VIEW IF NOT EXISTS v_sync_status AS
SELECT
    status,
    COUNT(*) as count,
    ROUND(COUNT(*) * 100.0 / (SELECT COUNT(*) FROM sync_records), 2) as percent
FROM sync_records
GROUP BY status;

-- View: Erros mais comuns
CREATE VIEW IF NOT EXISTS v_top_errors AS
SELECT
    error_code,
    error,
    COUNT(*) as frequency,
    GROUP_CONCAT(id LIMIT 3) as examples
FROM dlq_records
GROUP BY error_code, error
ORDER BY frequency DESC
LIMIT 10;

-- View: Registros em risco (nunca sincronizados)
CREATE VIEW IF NOT EXISTS v_at_risk_records AS
SELECT
    r.id,
    r.email,
    r.name,
    COUNT(d.id) as retry_attempts,
    MAX(d.timestamp) as last_attempt,
    d.error_code,
    d.error
FROM raw_records r
LEFT JOIN dlq_records d ON r.id = d.id
WHERE r.id NOT IN (SELECT id FROM sync_records WHERE status = 'synced')
GROUP BY r.id;
