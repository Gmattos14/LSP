"""
Testes para resiliência do pipeline legacy-sync
"""
import pytest
import json
import time
from unittest.mock import Mock, patch, MagicMock
from pathlib import Path

from client import ResilientClient, IdempotencyKey, DeadLetterQueue, RetryConfig
from models import NormalizedRecord, ErrorRecord
from api_mock import MockAPIServer


class TestIdempotencyKey:
    """Testa geração de chaves de idempotência"""

    def test_same_record_same_key(self):
        """Mesmo record deve gerar mesma chave"""
        record = NormalizedRecord(
            id="123",
            name="João Silva",
            email="joao@example.com",
            phone="11999999999",
            salary=5000.0,
            birth_date="1990-01-01"
        )

        key1 = IdempotencyKey.generate(record)
        key2 = IdempotencyKey.generate(record)

        assert key1 == key2

    def test_different_records_different_keys(self):
        """Records diferentes devem gerar chaves diferentes"""
        record1 = NormalizedRecord(
            id="123",
            name="João Silva",
            email="joao@example.com",
            phone="11999999999",
            salary=5000.0,
            birth_date="1990-01-01"
        )

        record2 = NormalizedRecord(
            id="124",
            name="Maria Santos",
            email="maria@example.com",
            phone="11988888888",
            salary=6000.0,
            birth_date="1992-02-02"
        )

        assert IdempotencyKey.generate(record1) != IdempotencyKey.generate(record2)


class TestDeadLetterQueue:
    """Testa Dead-Letter Queue"""

    def test_add_to_dlq(self, tmp_path):
        """Adiciona record à DLQ"""
        dlq_path = tmp_path / "dlq.jsonl"
        dlq = DeadLetterQueue(str(dlq_path))

        error_record = ErrorRecord(
            id="123",
            email="joao@example.com",
            error="Connection timeout",
            error_code=500
        )

        dlq.add(error_record, attempt=3, max_retries=5)

        assert dlq_path.exists()
        with open(dlq_path) as f:
            line = f.readline()
            entry = json.loads(line)

        assert entry["record"]["id"] == "123"
        assert entry["attempts"] == 3
        assert entry["status"] == "failed_permanently"

    def test_get_all_dlq(self, tmp_path):
        """Lê todos os records da DLQ"""
        dlq_path = tmp_path / "dlq.jsonl"
        dlq = DeadLetterQueue(str(dlq_path))

        for i in range(3):
            error_record = ErrorRecord(
                id=f"id_{i}",
                email=f"user{i}@example.com",
                error="Failed",
                error_code=400
            )
            dlq.add(error_record, attempt=5, max_retries=5)

        records = dlq.get_all()
        assert len(records) == 3
        assert all(r["status"] == "failed_permanently" for r in records)


class TestRetryConfig:
    """Testa configuração de retry"""

    def test_exponential_backoff(self):
        """Testa cálculo de exponential backoff"""
        config = RetryConfig(base_delay=1.0, backoff_factor=2.0, jitter=False)
        client = ResilientClient(retry_config=config)

        delays = [client._calculate_backoff(i) for i in range(5)]

        # Sem jitter: 1, 2, 4, 8, 16
        expected = [1.0, 2.0, 4.0, 8.0, 16.0]
        assert delays == expected

    def test_max_delay_cap(self):
        """Delay máximo nunca excede o limite"""
        config = RetryConfig(
            base_delay=1.0,
            backoff_factor=2.0,
            max_delay=10.0,
            jitter=False
        )
        client = ResilientClient(retry_config=config)

        delays = [client._calculate_backoff(i) for i in range(10)]

        assert all(d <= 10.0 for d in delays)
        assert delays[-1] == 10.0

    def test_jitter_variance(self):
        """Com jitter, delays variam"""
        config = RetryConfig(base_delay=1.0, backoff_factor=2.0, jitter=True)
        client = ResilientClient(retry_config=config)

        delays1 = [client._calculate_backoff(2) for _ in range(5)]
        delays2 = [client._calculate_backoff(2) for _ in range(5)]

        # Pelo menos alguns delays devem ser diferentes
        assert len(set(delays1)) > 1 or len(set(delays2)) > 1


class TestResilientClient:
    """Testa cliente resiliente"""

    @pytest.fixture
    def client(self, tmp_path):
        """Cria cliente para testes"""
        dlq_path = tmp_path / "dlq.jsonl"
        return ResilientClient(
            api_url="http://localhost:8888",
            retry_config=RetryConfig(max_retries=3),
            dlq_path=str(dlq_path)
        )

    def test_successful_send(self, client):
        """Envia record com sucesso"""
        record = NormalizedRecord(
            id="123",
            name="João Silva",
            email="joao@example.com",
            phone="11999999999",
            salary=5000.0,
            birth_date="1990-01-01"
        )

        with patch.object(client.session, "post") as mock_post:
            mock_post.return_value.status_code = 200

            result = client._send_record(record)

            assert result is True
            assert client.stats["successful"] == 1

    def test_retry_on_502(self, client):
        """Tenta novamente em erro 502"""
        record = NormalizedRecord(
            id="123",
            name="João Silva",
            email="joao@example.com",
            phone="11999999999",
            salary=5000.0,
            birth_date="1990-01-01"
        )

        with patch.object(client.session, "post") as mock_post:
            # Falha 502 duas vezes, depois sucesso
            responses = [
                MagicMock(status_code=502),
                MagicMock(status_code=502),
                MagicMock(status_code=200)
            ]
            mock_post.side_effect = responses

            with patch("time.sleep"):  # Pula o sleep para teste ser rápido
                result = client._send_record(record)

            assert result is True
            assert mock_post.call_count == 3
            assert client.stats["retried"] == 2

    def test_no_retry_on_400(self, client):
        """Não tenta novamente em erro 400"""
        record = NormalizedRecord(
            id="123",
            name="João Silva",
            email="joao@example.com",
            phone="11999999999",
            salary=5000.0,
            birth_date="1990-01-01"
        )

        with patch.object(client.session, "post") as mock_post:
            mock_response = MagicMock()
            mock_response.status_code = 400
            mock_response.text = "Invalid data"
            mock_post.return_value = mock_response

            result = client._send_record(record)

            assert result is False
            assert mock_post.call_count == 1
            assert client.stats["failed_permanent"] == 1

    def test_dlq_on_permanent_failure(self, client):
        """Adiciona à DLQ após falhas permanentes"""
        record = NormalizedRecord(
            id="123",
            name="João Silva",
            email="joao@example.com",
            phone="11999999999",
            salary=5000.0,
            birth_date="1990-01-01"
        )

        with patch.object(client.session, "post") as mock_post:
            mock_post.return_value.status_code = 400
            mock_post.return_value.text = "Invalid"

            client._send_record(record)

            dlq_records = client.dlq.get_all()
            assert len(dlq_records) == 1
            assert dlq_records[0]["record"]["id"] == "123"

    def test_batch_sync(self, client):
        """Sincroniza batch de records"""
        records = [
            NormalizedRecord(
                id=f"id_{i}",
                name=f"User {i}",
                email=f"user{i}@example.com",
                phone="11999999999",
                salary=5000.0,
                birth_date="1990-01-01"
            )
            for i in range(5)
        ]

        with patch.object(client.session, "post") as mock_post:
            mock_post.return_value.status_code = 200

            stats = client.sync_batch(records)

            assert stats["total_records"] == 5
            assert stats["successful"] == 5
            assert mock_post.call_count == 5

    def test_stats_calculation(self, client):
        """Calcula estatísticas corretamente"""
        with patch.object(client.session, "post") as mock_post:
            # 7 sucessos, 3 falhas
            responses = [MagicMock(status_code=200)] * 7 + [
                MagicMock(status_code=400, text="Error")
            ] * 3
            mock_post.side_effect = responses

            for i in range(10):
                record = NormalizedRecord(
                    id=f"id_{i}",
                    name=f"User {i}",
                    email=f"user{i}@example.com",
                    phone="11999999999",
                    salary=5000.0,
                    birth_date="1990-01-01"
                )
                client._send_record(record)

            stats = client.get_stats()

            assert stats["total_records"] == 10
            assert stats["successful"] == 7
            assert stats["failed_permanent"] == 3
            assert pytest.approx(stats["success_rate"], 0.1) == 70.0


class TestIntegration:
    """Testes de integração com API mock"""

    @pytest.fixture
    def api_server(self):
        """Inicia servidor API mock"""
        server = MockAPIServer()
        server.start()
        time.sleep(0.5)  # Aguarda servidor estar pronto
        yield server
        server.stop()

    def test_end_to_end_sync(self, api_server):
        """Teste end-to-end com servidor real"""
        client = ResilientClient(
            api_url="http://localhost:8888",
            batch_size=2,
            retry_config=RetryConfig(max_retries=2)
        )

        records = [
            NormalizedRecord(
                id=f"id_{i}",
                name=f"User {i}",
                email=f"user{i}@example.com",
                phone="11999999999",
                salary=5000.0 + i * 100,
                birth_date="1990-01-01"
            )
            for i in range(5)
        ]

        stats = client.sync_batch(records)

        # Deve ter sincronizado todos com sucesso
        assert stats["successful"] > 0
        assert stats["total_records"] == 5

        # Verifica status da API
        api_stats = api_server.stats()
        assert api_stats["successful_records"] > 0

        client.close()


if __name__ == "__main__":
    pytest.main([__file__, "-v", "--tb=short"])
