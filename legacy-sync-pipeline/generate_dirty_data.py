"""
Gerador de dados sujos para simular CSV de cliente real.
Problemas incluem: encoding misto, datas em formatos diferentes, nulos,
telefones despadronizados e duplicatas.
"""
import csv
import random
from pathlib import Path
from datetime import datetime, timedelta


def generate_dirty_data(output_file: str = "data/raw.csv", num_records: int = 1000):
    """Gera CSV com dados propositalmente quebrados."""

    Path("data").mkdir(exist_ok=True)

    # Nomes e sobrenomes para dados realistas
    first_names = ["João", "Maria", "Carlos", "Ana", "Pedro", "Fernanda", "Lucas", "Patricia"]
    last_names = ["Silva", "Santos", "Oliveira", "Pereira", "Costa", "Ferreira", "Rodrigues", "Martins"]

    # Emails (alguns com problemas)
    domains = ["gmail.com", "hotmail.com", "example.com", "", None]

    # Telefones despadronizados
    def generate_phone():
        """Gera telefone em diferentes formatos."""
        base = str(random.randint(11999000000, 11999999999))
        formats = [
            base,  # Sem formatação
            f"({base[:2]}) {base[2:7]}-{base[7:]}",  # Com parênteses
            f"+55 {base[:2]} {base[2:7]}-{base[7:]}",  # Com país
            f"{base[:2]} {base[2:7]}-{base[7:]}",  # Sem área em parênteses
            "",  # Vazio
            None,  # None
        ]
        return random.choice(formats)

    # Datas em diferentes formatos
    def generate_date():
        """Gera data em diferentes formatos."""
        base_date = datetime(2020, 1, 1) + timedelta(days=random.randint(0, 1460))
        formats = [
            base_date.strftime("%d/%m/%Y"),  # DD/MM/YYYY (padrão BR)
            base_date.strftime("%Y-%m-%d"),  # ISO 8601
            base_date.strftime("%m/%d/%Y"),  # Formato US (errado!)
            "",  # Vazio
            None,  # None
        ]
        return random.choice(formats)

    # Encondings mistos (simular dados corrompidos)
    records = []
    for i in range(num_records):
        name = f"{random.choice(first_names)} {random.choice(last_names)}"
        email = f"{name.lower().replace(' ', '.')}@{random.choice(domains)}" if random.choice(domains) else ""
        phone = generate_phone()
        date_created = generate_date()

        # Simular alguns valores nulos
        if random.random() < 0.1:
            email = None
        if random.random() < 0.05:
            phone = None

        records.append({
            "id": i + 1,
            "name": name,
            "email": email or "",
            "phone": phone or "",
            "created_at": date_created or "",
            "salary": round(random.uniform(2000, 15000), 2) if random.random() > 0.05 else "",
        })

    # Adicionar duplicatas intencionais
    num_duplicates = max(1, num_records // 50)  # 2% de duplicatas
    for _ in range(num_duplicates):
        duplicate = records[random.randint(0, len(records) - 1)].copy()
        # Mudar apenas ID para parecer novo (mas dados iguais = deveria ser rejeitado)
        duplicate["id"] = random.randint(10000, 99999)
        records.append(duplicate)

    # Embaralhar
    random.shuffle(records)

    # Escrever CSV
    with open(output_file, "w", newline="", encoding="utf-8") as f:
        fieldnames = ["id", "name", "email", "phone", "created_at", "salary"]
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(records)

    print(f"✓ Gerados {len(records)} registros em {output_file}")
    return len(records)


if __name__ == "__main__":
    generate_dirty_data()
