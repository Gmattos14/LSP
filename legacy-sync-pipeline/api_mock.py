"""
API simulada que falha de propósito para testar resiliência do cliente.
Retorna 429, 502, timeouts e duplicatas intencionais.
"""
from http.server import HTTPServer, BaseHTTPRequestHandler
import json
import threading
import time
import logging
from typing import Dict, Set
import random


logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


class MockAPIHandler(BaseHTTPRequestHandler):
    """Handler para API que simula falhas."""

    # Variáveis compartilhadas entre requisições
    successful_records: Set[int] = set()
    duplicates_accepted: int = 0
    failure_rate: float = 0.3  # 30% de falhas
    server_slow: bool = False

    def do_POST(self):
        """Processa POST /records."""
        if self.path != "/records":
            self.send_error(404)
            return

        try:
            content_length = int(self.headers.get("Content-Length", 0))
            body = self.rfile.read(content_length)
            data = json.loads(body)

            record_id = data.get("source_id")

            # Simular timeout ocasional
            if random.random() < 0.1:
                logger.warning(f"Timeout simulado para record {record_id}")
                time.sleep(10)  # Vai dar timeout no cliente
                self.send_error(500, "Timeout simulado")
                return

            # Simular 502 Bad Gateway
            if random.random() < 0.15:
                logger.warning(f"502 simulado para record {record_id}")
                self.send_error(502, "Bad Gateway")
                return

            # Simular 429 Too Many Requests
            if random.random() < 0.2:
                logger.warning(f"429 simulado para record {record_id}")
                self.send_response(429)
                self.send_header("Retry-After", "2")  # Volta em 2 segundos
                self.end_headers()
                self.wfile.write(json.dumps({"error": "Too Many Requests"}).encode())
                return

            # Simular servidor lento
            if self.server_slow:
                time.sleep(5)

            # 70% de chance de sucesso
            if random.random() < (1 - self.failure_rate):
                # Checar idempotência (mesmo ID já foi aceito)
                if record_id in self.successful_records:
                    logger.info(f"Duplicata aceita: {record_id}")
                    self.duplicates_accepted += 1

                self.successful_records.add(record_id)

                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.end_headers()
                response = {
                    "id": record_id,
                    "status": "inserted",
                    "message": f"Record {record_id} processado com sucesso"
                }
                self.wfile.write(json.dumps(response).encode())
                logger.info(f"✓ Record {record_id} inserido")
            else:
                # Falha aleatória
                self.send_error(500, "Internal Server Error - Falha aleatória simulada")
                logger.warning(f"Erro 500 simulado para record {record_id}")

        except Exception as e:
            logger.error(f"Erro ao processar request: {e}")
            self.send_error(500, str(e))

    def log_message(self, format, *args):
        """Suprime logs padrão."""
        pass


class MockAPIServer:
    """Servidor API mock em thread."""

    def __init__(self, host: str = "127.0.0.1", port: int = 8888):
        self.host = host
        self.port = port
        self.server = None
        self.thread = None

    def start(self):
        """Inicia servidor em background."""
        self.server = HTTPServer((self.host, self.port), MockAPIHandler)
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()
        logger.info(f"✓ Mock API iniciada em {self.host}:{self.port}")

    def stop(self):
        """Para o servidor."""
        if self.server:
            self.server.shutdown()
            logger.info("✓ Mock API parada")

    def set_failure_rate(self, rate: float):
        """Altera taxa de falha (0.0 a 1.0)."""
        MockAPIHandler.failure_rate = rate
        logger.info(f"Taxa de falha alterada para {rate*100:.0f}%")

    def set_slow_mode(self, enabled: bool):
        """Ativa/desativa modo lento."""
        MockAPIHandler.server_slow = enabled
        logger.info(f"Modo lento: {'ON' if enabled else 'OFF'}")

    def get_stats(self) -> Dict:
        """Retorna estatísticas."""
        return {
            "successful_records": len(MockAPIHandler.successful_records),
            "duplicates_accepted": MockAPIHandler.duplicates_accepted,
            "failure_rate": MockAPIHandler.failure_rate,
        }


if __name__ == "__main__":
    api = MockAPIServer()
    api.start()
    try:
        while True:
            time.sleep(1)
    except KeyboardInterrupt:
        api.stop()
