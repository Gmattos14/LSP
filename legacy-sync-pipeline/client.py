import requests
import json
import time
import logging
from typing import List, Dict, Any, Optional
from dataclasses import dataclass
from pathlib import Path
from datetime import datetime
import hashlib

from models import RawRecord, NormalizedRecord, ErrorRecord

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


@dataclass
class RetryConfig:
    max_retries: int = 5
    base_delay: float = 1.0  # segundos
    max_delay: float = 60.0  # segundos
    backoff_factor: float = 2.0
    jitter: bool = True


class IdempotencyKey:
    """Gera chave de idempotência única por record"""

    @staticmethod
    def generate(record: NormalizedRecord) -> str:
        """Hash baseado em dados críticos do record"""
        data = f"{record.id}|{record.email}|{record.salary}|{record.phone}"
        return hashlib.md5(data.encode()).hexdigest()


class DeadLetterQueue:
    """Fila de letras mortas para registros que falharam permanentemente"""

    def __init__(self, path: str = "data/dlq.jsonl"):
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)

    def add(self, error_record: ErrorRecord, attempt: int, max_retries: int):
        """Adiciona registro à DLQ"""
        entry = {
            "timestamp": datetime.utcnow().isoformat(),
            "record": error_record.model_dump(),
            "attempts": attempt,
            "max_retries": max_retries,
            "status": "failed_permanently"
        }
        with open(self.path, "a") as f:
            f.write(json.dumps(entry, default=str) + "\n")
        logger.error(f"Record adicionado à DLQ: {error_record.id}")

    def get_all(self) -> List[Dict]:
        """Lê todos os registros da DLQ"""
        if not self.path.exists():
            return []
        with open(self.path, "r") as f:
            return [json.loads(line) for line in f]


class ResilientClient:
    """Cliente resiliente para sincronizar dados com API"""

    def __init__(
        self,
        api_url: str = "http://localhost:8888",
        batch_size: int = 100,
        retry_config: Optional[RetryConfig] = None,
        dlq_path: str = "data/dlq.jsonl"
    ):
        self.api_url = api_url
        self.batch_size = batch_size
        self.retry_config = retry_config or RetryConfig()
        self.dlq = DeadLetterQueue(dlq_path)
        self.session = requests.Session()
        self.stats = {
            "total_records": 0,
            "successful": 0,
            "failed_permanent": 0,
            "retried": 0,
        }

    def _calculate_backoff(self, attempt: int) -> float:
        """Calcula delay com exponential backoff + jitter"""
        delay = min(
            self.retry_config.base_delay * (self.retry_config.backoff_factor ** attempt),
            self.retry_config.max_delay
        )

        if self.retry_config.jitter:
            import random
            delay = delay * (0.5 + random.random())

        return delay

    def _send_record(
        self,
        record: NormalizedRecord,
        attempt: int = 0
    ) -> bool:
        """Envia um record com retry automático"""
        idempotency_key = IdempotencyKey.generate(record)

        payload = {
            "data": record.model_dump(),
            "idempotency_key": idempotency_key
        }

        try:
            response = self.session.post(
                f"{self.api_url}/sync",
                json=payload,
                timeout=10
            )

            if response.status_code == 200:
                logger.info(f"✓ Record {record.id} sincronizado com sucesso")
                self.stats["successful"] += 1
                return True

            # 429 Too Many Requests - retry
            if response.status_code == 429:
                retry_after = int(response.headers.get("Retry-After", 1))
                logger.warning(
                    f"⚠ 429 Too Many Requests para record {record.id}. "
                    f"Retry-After: {retry_after}s"
                )
                if attempt < self.retry_config.max_retries:
                    time.sleep(retry_after)
                    self.stats["retried"] += 1
                    return self._send_record(record, attempt + 1)

            # 502 Bad Gateway - retry com backoff
            if response.status_code == 502:
                logger.warning(f"⚠ 502 Bad Gateway para record {record.id}")
                if attempt < self.retry_config.max_retries:
                    delay = self._calculate_backoff(attempt)
                    logger.info(f"  Aguardando {delay:.2f}s antes do retry...")
                    time.sleep(delay)
                    self.stats["retried"] += 1
                    return self._send_record(record, attempt + 1)

            # 400 Bad Request - não retry (erro no dados)
            if response.status_code == 400:
                logger.error(f"✗ 400 Bad Request para record {record.id}: {response.text}")
                error_record = ErrorRecord(
                    id=record.id,
                    email=record.email,
                    error=f"Bad Request: {response.text}",
                    error_code=400
                )
                self.dlq.add(error_record, attempt, self.retry_config.max_retries)
                self.stats["failed_permanent"] += 1
                return False

            # Outros erros
            logger.error(
                f"✗ Erro {response.status_code} para record {record.id}: {response.text}"
            )
            return False

        except requests.Timeout:
            logger.warning(f"⚠ Timeout para record {record.id}")
            if attempt < self.retry_config.max_retries:
                delay = self._calculate_backoff(attempt)
                time.sleep(delay)
                self.stats["retried"] += 1
                return self._send_record(record, attempt + 1)

        except Exception as e:
            logger.error(f"✗ Erro ao sincronizar record {record.id}: {e}")
            error_record = ErrorRecord(
                id=record.id,
                email=record.email,
                error=str(e),
                error_code=500
            )
            self.dlq.add(error_record, attempt, self.retry_config.max_retries)
            self.stats["failed_permanent"] += 1
            return False

        # Falha permanente
        logger.error(f"✗ Record {record.id} falhou após {attempt} tentativas")
        self.stats["failed_permanent"] += 1
        return False

    def sync_batch(self, records: List[NormalizedRecord]) -> Dict[str, Any]:
        """Sincroniza um batch de records"""
        logger.info(f"Sincronizando batch com {len(records)} records...")

        self.stats["total_records"] += len(records)

        for record in records:
            self._send_record(record)

        logger.info(
            f"Batch completo. Sucesso: {self.stats['successful']}, "
            f"Falhas: {self.stats['failed_permanent']}, "
            f"Retries: {self.stats['retried']}"
        )

        return self.stats

    def sync_file(self, csv_path: str, normalized: bool = False) -> Dict[str, Any]:
        """Sincroniza records de um arquivo CSV"""
        import csv

        logger.info(f"Sincronizando arquivo: {csv_path}")

        records = []
        with open(csv_path, "r", encoding="utf-8") as f:
            reader = csv.DictReader(f)
            for row in reader:
                if normalized:
                    record = NormalizedRecord(**row)
                else:
                    raw = RawRecord(**row)
                    record = NormalizedRecord.from_raw(raw)

                records.append(record)

        # Processa em batches
        for i in range(0, len(records), self.batch_size):
            batch = records[i:i + self.batch_size]
            self.sync_batch(batch)
            # Pequena pausa entre batches
            if i + self.batch_size < len(records):
                time.sleep(0.5)

        return self.stats

    def get_stats(self) -> Dict[str, Any]:
        """Retorna estatísticas de sincronização"""
        dlq_count = len(self.dlq.get_all())
        return {
            **self.stats,
            "dlq_records": dlq_count,
            "success_rate": (
                self.stats["successful"] / self.stats["total_records"] * 100
                if self.stats["total_records"] > 0 else 0
            )
        }

    def close(self):
        """Fecha a sessão"""
        self.session.close()
