"""
Configurações centralizadas do projeto PNCP com Pydantic Settings.
Lê variáveis de ambiente e fornece valores padrão seguros.
"""

from __future__ import annotations

from functools import lru_cache

from pydantic import Field, field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """
    Configurações do projeto.
    Todas as variáveis podem ser sobrescritas por variáveis de ambiente
    ou por um arquivo .env na raiz do projeto.
    """

    # MongoDB
    mongo_uri: str = Field(
        default="mongodb+srv://user:password@cluster.mongodb.net/?appName=cluster",
        description="Connection string do MongoDB Atlas",
    )
    mongo_db: str = Field(default="pncp", description="Nome do banco de dados")

    # API PNCP
    pncp_base_url: str = Field(
        default="https://pncp.gov.br/api/consulta/v1/contratacoes/publicacao",
        description="URL base da API de consulta do PNCP",
    )
    pncp_modalidade: int = Field(
        default=8,
        description="Código de modalidade (8 = dispensa de licitação)",
    )
    pncp_tamanho_pagina: int = Field(
        default=20,
        ge=1,
        le=500,
        description="Quantidade de registros por página",
    )
    pncp_delay_segundos: float = Field(
        default=1.5,
        ge=0.0,
        description="Delay entre requisições paginadas (segundos)",
    )
    pncp_timeout_connect: int = Field(default=10, description="Timeout de conexão (segundos)")
    pncp_timeout_read: int = Field(default=15, description="Timeout de leitura (segundos)")
    pncp_tentativas: int = Field(default=3, ge=1, description="Tentativas de retry por página")

    # Spark
    spark_app_name: str = Field(default="PNCP-Pipeline")
    spark_shuffle_partitions: int = Field(default=4, ge=1)
    spark_driver_memory: str = Field(default="2g")

    # Ollama (chatbot)
    ollama_model: str = Field(default="llama3.2:latest")
    ollama_host: str = Field(default="http://127.0.0.1:11434")
    ollama_timeout: int = Field(default=120, ge=10)

    # MCP
    mcp_max_agent_iterations: int = Field(default=10, ge=1)

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        case_sensitive=False,
        extra="ignore",
    )

    @field_validator("mongo_uri")
    @classmethod
    def validate_mongo_uri(cls, v: str) -> str:
        if not v.startswith(("mongodb://", "mongodb+srv://")):
            raise ValueError("MONGO_URI deve começar com 'mongodb://' ou 'mongodb+srv://'")
        return v

    @property
    def pncp_timeout(self) -> tuple[int, int]:
        """Tupla (connect, read) para uso no requests."""
        return (self.pncp_timeout_connect, self.pncp_timeout_read)


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    """Retorna a instância singleton de Settings."""
    return Settings()
