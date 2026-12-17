#!/usr/bin/env python3
"""
Legacy Sync Pipeline - Demonstração de FDE (Full Data Engineer)
Integra: data generation, validation, resilient sync, error handling, reconciliation
"""

import argparse
import logging
import time
import sqlite3
from pathlib import Path
from typing import Optional

from generate_dirty_data import generate_dirty_csv
from api_mock import MockAPIServer
from client import ResilientClient, RetryConfig
from models import NormalizedRecord

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


class PipelineOrchestrator:
    """Orquestra todo o pipeline de sincronização"""

    def __init__(self, data_dir: str = "data", db_path: str = "data/sync.db"):
        self.data_dir = Path(data_dir)
        self.data_dir.mkdir(exist_ok=True)
        self.db_path = db_path
        self.api_server: Optional[MockAPIServer] = None
        self.client: Optional[ResilientClient] = None

    def setup_database(self):
        """Cria tabelas para rastreamento"""
        logger.info("🗄️  Configurando banco de dados...")

        conn = sqlite3.connect(self.db_path)
        cursor = conn.cursor()

        # Tabela de registros sincronizados
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS sync_records (
                id TEXT PRIMARY KEY,
                email TEXT NOT NULL,
                name TEXT,
                phone TEXT,
                salary REAL,
                birth_date TEXT,
                idempotency_key TEXT UNIQUE,
                status TEXT DEFAULT 'pending',
                sync_timestamp DATETIME DEFAULT CURRENT_TIMESTAMP,
                attempt_count INTEGER DEFAULT 0
            )
        """)

        # Tabela de registros em DLQ
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS dlq_records (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                record_id TEXT NOT NULL,
                email TEXT,
                error TEXT,
                error_code INTEGER,
                attempt_count INTEGER,
                timestamp DATETIME DEFAULT CURRENT_TIMESTAMP
            )
        """)

        conn.commit()
        conn.close()
        logger.info("✓ Banco de dados configurado")

    def generate_data(self, num_records: int = 100):
        """Gera dados sujos para demonstração"""
        logger.info(f"📊 Gerando {num_records} registros com dados sujos...")

        csv_path = self.data_dir / "raw.csv"
        generate_dirty_csv(str(csv_path), num_records=num_records)

        logger.info(f"✓ Dados gerados: {csv_path}")
        return csv_path

    def start_api_server(self, failure_rate: float = 0.1):
        """Inicia servidor API mock"""
        logger.info(f"🚀 Iniciando servidor API mock (failure_rate={failure_rate})...")

        self.api_server = MockAPIServer()
        self.api_server.failure_rate = failure_rate
        self.api_server.start()

        # Aguarda servidor estar pronto
        time.sleep(1)
        logger.info("✓ Servidor API rodando em http://localhost:8888")

    def create_client(self, batch_size: int = 50, max_retries: int = 5):
        """Cria cliente resiliente"""
        logger.info(f"🔧 Configurando cliente (batch_size={batch_size}, max_retries={max_retries})...")

        retry_config = RetryConfig(
            max_retries=max_retries,
            base_delay=0.5,
            max_delay=10.0,
            backoff_factor=2.0
        )

        self.client = ResilientClient(
            api_url="http://localhost:8888",
            batch_size=batch_size,
            retry_config=retry_config,
            dlq_path=str(self.data_dir / "dlq.jsonl")
        )

        logger.info("✓ Cliente configurado")

    def sync_data(self, csv_path: str):
        """Sincroniza dados do CSV"""
        logger.info(f"🔄 Iniciando sincronização de {csv_path}...")

        if not self.client:
            raise RuntimeError("Cliente não foi inicializado")

        start_time = time.time()

        try:
            stats = self.client.sync_file(str(csv_path))

            elapsed = time.time() - start_time

            logger.info(f"""
            ✓ Sincronização completa em {elapsed:.2f}s
              - Total: {stats['total_records']}
              - Sucesso: {stats['successful']}
              - Falhas permanentes: {stats['failed_permanent']}
              - Retries: {stats['retried']}
              - Taxa sucesso: {stats.get('success_rate', 0):.1f}%
            """)

            return stats

        except Exception as e:
            logger.error(f"✗ Erro durante sincronização: {e}")
            raise

    def show_api_stats(self):
        """Mostra estatísticas da API"""
        if not self.api_server:
            logger.warning("Servidor API não iniciado")
            return

        stats = self.api_server.stats()
        logger.info(f"""
        📈 Estatísticas do Servidor API:
          - Registros bem-sucedidos: {stats['successful_records']}
          - Duplicatas aceitas (idempotência): {stats['duplicates_accepted']}
          - Requests processadas: {stats['requests_processed']}
        """)

    def stop_api_server(self):
        """Para o servidor API"""
        if self.api_server:
            logger.info("🛑 Parando servidor API...")
            self.api_server.stop()
            logger.info("✓ Servidor API parado")

    def show_dlq_records(self):
        """Mostra registros em Dead-Letter Queue"""
        if not self.client:
            logger.warning("Cliente não foi inicializado")
            return

        dlq_records = self.client.dlq.get_all()

        if not dlq_records:
            logger.info("✓ Dead-Letter Queue vazia (sem falhas permanentes!)")
            return

        logger.info(f"""
        📋 Dead-Letter Queue ({len(dlq_records)} registros):
        """)

        for record in dlq_records[:5]:  # Mostra primeiros 5
            logger.info(f"""
          - ID: {record['record']['id']}
            Email: {record['record']['email']}
            Erro: {record['record']['error']}
            Tentativas: {record['attempts']}
        """)

        if len(dlq_records) > 5:
            logger.info(f"  ... e mais {len(dlq_records) - 5} registros na DLQ")

    def run_full_pipeline(
        self,
        num_records: int = 100,
        failure_rate: float = 0.1,
        max_retries: int = 5
    ):
        """Executa pipeline completo"""
        logger.info("=" * 70)
        logger.info("🚀 INICIANDO LEGACY SYNC PIPELINE - DEMONSTRAÇÃO FDE")
        logger.info("=" * 70)

        try:
            # 1. Setup
            self.setup_database()

            # 2. Gera dados sujos
            csv_path = self.generate_data(num_records)

            # 3. Inicia API mock
            self.start_api_server(failure_rate)

            # 4. Cria cliente
            self.create_client(max_retries=max_retries)

            # 5. Sincroniza dados
            stats = self.sync_data(csv_path)

            # 6. Mostra resultados
            time.sleep(0.5)  # Aguarda últimas requisições
            self.show_api_stats()
            self.show_dlq_records()

            logger.info("""
            ✓ PIPELINE CONCLUÍDO COM SUCESSO

            Próximos passos:
            1. Revisar arquivos:
               - data/raw.csv (dados brutos)
               - data/dlq.jsonl (falhas permanentes)

            2. Executar reconciliação:
               sqlite3 data/sync.db < reconciliation.sql

            3. Analisar dados sincronizados
            """)

            return stats

        except Exception as e:
            logger.error(f"✗ Erro no pipeline: {e}", exc_info=True)
            raise

        finally:
            # Cleanup
            if self.client:
                self.client.close()
            self.stop_api_server()


def main():
    parser = argparse.ArgumentParser(
        description="Legacy Sync Pipeline - Demonstração de Habilidades FDE"
    )
    parser.add_argument(
        "--records",
        type=int,
        default=100,
        help="Número de registros para gerar (padrão: 100)"
    )
    parser.add_argument(
        "--failure-rate",
        type=float,
        default=0.1,
        help="Taxa de falha da API (0.0-1.0, padrão: 0.1)"
    )
    parser.add_argument(
        "--max-retries",
        type=int,
        default=5,
        help="Máximo de retries por record (padrão: 5)"
    )
    parser.add_argument(
        "--data-dir",
        default="data",
        help="Diretório para dados (padrão: data)"
    )

    args = parser.parse_args()

    orchestrator = PipelineOrchestrator(data_dir=args.data_dir)

    try:
        stats = orchestrator.run_full_pipeline(
            num_records=args.records,
            failure_rate=args.failure_rate,
            max_retries=args.max_retries
        )

        return 0 if stats["failed_permanent"] == 0 else 1

    except KeyboardInterrupt:
        logger.info("\n⚠️  Pipeline interrompido pelo usuário")
        return 130

    except Exception as e:
        logger.error(f"✗ Erro fatal: {e}", exc_info=True)
        return 1


if __name__ == "__main__":
    exit(main())
