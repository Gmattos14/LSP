"""
Modelos Pydantic para validação e normalização de dados.
Trata encoding misto, datas, telefones, etc.
"""
from pydantic import BaseModel, field_validator, Field
from datetime import datetime
from typing import Optional
import re
from dateutil import parser as date_parser


class RawRecord(BaseModel):
    """Modelo para dados brutos do CSV (com strings)."""
    id: str
    name: str
    email: str
    phone: str
    birth_date: str
    salary: str

    class Config:
        str_strip_whitespace = True


class NormalizedRecord(BaseModel):
    """Modelo para dados normalizados e validados."""
    id: str
    name: str
    email: Optional[str] = None
    phone: Optional[str] = None
    birth_date: Optional[str] = None
    salary: Optional[float] = None

    class Config:
        json_schema_extra = {
            "example": {
                "id": "123",
                "name": "João Silva",
                "email": "joao@example.com",
                "phone": "11999999999",
                "birth_date": "1990-01-01",
                "salary": 5000.00,
            }
        }

    @field_validator("id", mode="before")
    @classmethod
    def validate_id(cls, v):
        """Valida ID (pode ser string ou int)."""
        if isinstance(v, str):
            v = v.strip()
            if not v or v.lower() == "null":
                raise ValueError("ID não pode ser vazio")
        elif isinstance(v, int):
            v = str(v)
        return str(v)

    @field_validator("name", mode="before")
    @classmethod
    def validate_name(cls, v):
        """Normaliza nome."""
        if isinstance(v, str):
            v = v.strip()
            # Remove caracteres especiais perigosos
            v = re.sub(r"\s+", " ", v)
            if not v or v.lower() == "null":
                raise ValueError("Nome não pode ser vazio")
        return v

    @field_validator("email", mode="before")
    @classmethod
    def validate_email(cls, v):
        """Normaliza e valida email."""
        if not v or (isinstance(v, str) and v.strip().lower() in ("", "null", "n/a", "none")):
            return None

        if isinstance(v, str):
            v = v.strip().lower()
            if "@" not in v or not re.match(r"^[^\s@]+@[^\s@]+\.[^\s@]+$", v):
                return None  # Email inválido = None (opcional)
        return v

    @field_validator("phone", mode="before")
    @classmethod
    def validate_phone(cls, v):
        """Normaliza telefone para 11 dígitos (Brasil)."""
        if not v or (isinstance(v, str) and v.strip().lower() in ("", "null", "n/a", "none")):
            return None

        if isinstance(v, str):
            # Remove tudo que não é dígito
            v = re.sub(r"\D", "", v)
            # Se tiver 11 dígitos, normaliza
            if len(v) == 11:
                return v
            # Se tiver 10, adiciona 9 (celular comum)
            elif len(v) == 10:
                return v[:2] + "9" + v[2:]

        return None  # Telefone inválido = None

    @field_validator("birth_date", mode="before")
    @classmethod
    def validate_date(cls, v):
        """Converte data de múltiplos formatos para ISO 8601."""
        if not v or (isinstance(v, str) and v.strip().lower() in ("", "null", "n/a", "none")):
            return None

        if isinstance(v, datetime):
            return v.strftime("%Y-%m-%d")

        if isinstance(v, str):
            try:
                # dateutil.parser é flexível com formatos mistos
                parsed = date_parser.parse(v, dayfirst=True)  # Prioriza DD/MM
                return parsed.strftime("%Y-%m-%d")
            except (ValueError, TypeError, date_parser.ParserError):
                return None

        return None

    @field_validator("salary", mode="before")
    @classmethod
    def validate_salary(cls, v):
        """Converte salary para float."""
        if not v or (isinstance(v, str) and v.strip().lower() in ("", "null", "n/a", "none")):
            return None

        try:
            if isinstance(v, str):
                v = v.replace(",", ".")  # Suporta separador decimal em português
            return float(v)
        except (ValueError, TypeError):
            return None


class ErrorRecord(BaseModel):
    """Registro que falhou em alguma etapa."""
    id: str
    email: str
    error: str
    error_code: int
    timestamp: datetime = Field(default_factory=datetime.utcnow)
