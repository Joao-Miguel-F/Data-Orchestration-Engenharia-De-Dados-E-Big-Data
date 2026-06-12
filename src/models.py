"""
Modelos Pydantic para o pipeline PNCP.
Define todos os schemas de dados utilizados nas camadas Bronze, Silver e Gold.
"""

from __future__ import annotations

from datetime import datetime
from enum import Enum
from typing import Any

from pydantic import BaseModel, Field, field_validator, model_validator


# ---------------------------------------------------------------------------
# Enums
# ---------------------------------------------------------------------------


class RamoMEI(str, Enum):
    OBRAS = "Obras"
    TI = "TI"
    SERVICOS = "Serviços"
    COMPRAS = "Compras"
    OUTROS = "Outros"


class FaixaValor(str, Enum):
    SEM_VALOR = "Sem valor informado"
    ATE_17600 = "Ate R$17.600"
    DE_17601_A_80000 = "R$17.601 a R$80.000"
    DE_80001_A_500000 = "R$80.001 a R$500.000"
    ACIMA_500000 = "Acima de R$500.000"


# ---------------------------------------------------------------------------
# Camada Bronze — dados brutos da API PNCP
# ---------------------------------------------------------------------------


class OrgaoEntidade(BaseModel):
    cnpj: str | None = None
    razao_social: str | None = Field(None, alias="razaoSocial")

    model_config = {"populate_by_name": True}


class UnidadeOrgao(BaseModel):
    municipio_nome: str | None = Field(None, alias="municipioNome")
    uf_sigla: str | None = Field(None, alias="ufSigla")

    model_config = {"populate_by_name": True}


class ContratacaoRaw(BaseModel):
    """Representação de um registro bruto da API PNCP (camada Bronze)."""

    numero_controle_pncp: str | None = Field(None, alias="numeroControlePNCP")
    orgao_entidade: OrgaoEntidade | None = Field(None, alias="orgaoEntidade")
    unidade_orgao: UnidadeOrgao | None = Field(None, alias="unidadeOrgao")
    data_publicacao_pncp: str | None = Field(None, alias="dataPublicacaoPncp")
    ano_compra: int | None = Field(None, alias="anoCompra")
    objeto_compra: str | None = Field(None, alias="objetoCompra")
    modalidade_id: int | None = Field(None, alias="modalidadeId")
    modalidade_nome: str | None = Field(None, alias="modalidadeNome")
    situacao_compra_id: int | None = Field(None, alias="situacaoCompraId")
    situacao_compra_nome: str | None = Field(None, alias="situacaoCompraNome")
    valor_total_estimado: float | None = Field(None, alias="valorTotalEstimado")

    model_config = {"populate_by_name": True, "extra": "allow"}

    @field_validator("valor_total_estimado", mode="before")
    @classmethod
    def coerce_float(cls, v: Any) -> float | None:
        if v is None:
            return None
        try:
            return float(v)
        except (TypeError, ValueError):
            return None


class PaginaAPI(BaseModel):
    """Resposta paginada da API PNCP."""

    data: list[dict[str, Any]] = Field(default_factory=list)
    total_paginas: int = Field(1, alias="totalPaginas")
    total_registros: int = Field(0, alias="totalRegistros")
    pagina_atual: int = Field(1, alias="paginaAtual")

    model_config = {"populate_by_name": True}


# ---------------------------------------------------------------------------
# Camada Silver — dados processados
# ---------------------------------------------------------------------------


class ContratacaoProcessada(BaseModel):
    """Registro transformado e enriquecido (camada Silver)."""

    numero_controle_pncp: str
    cnpj_orgao: str | None = None
    razao_social: str | None = None
    municipio_nome: str | None = None
    uf: str | None = None
    data_publicacao_pncp: str | None = None
    ano_compra: int | None = None
    objeto_compra: str | None = None
    modalidade_id: int | None = None
    modalidade_nome: str | None = None
    situacao_id: int | None = None
    situacao_nome: str | None = None
    valor_total_estimado: float | None = None
    ramo_mei: RamoMEI = RamoMEI.OUTROS
    data_coleta: str | None = None

    @field_validator("uf", mode="before")
    @classmethod
    def uppercase_uf(cls, v: Any) -> str | None:
        return v.upper() if isinstance(v, str) else v

    @field_validator("valor_total_estimado", mode="before")
    @classmethod
    def coerce_float(cls, v: Any) -> float | None:
        if v is None:
            return None
        try:
            return float(v)
        except (TypeError, ValueError):
            return None

    def to_mongo_dict(self) -> dict[str, Any]:
        """Serializa para dicionário seguro para persistência no MongoDB."""
        return self.model_dump(mode="json")


# ---------------------------------------------------------------------------
# Camada Gold — agregações analíticas
# ---------------------------------------------------------------------------


class GoldEstado(BaseModel):
    """Agregação por estado (gold_estado)."""

    periodo_inicio: str
    periodo_fim: str
    uf: str
    total_contratacoes: int
    valor_total: float
    orgaos_distintos: int
    data_atualizacao: str

    def to_mongo_dict(self) -> dict[str, Any]:
        return self.model_dump(mode="json")


class GoldAreaServico(BaseModel):
    """Agregação por ramo MEI (gold_area_de_servico)."""

    periodo_inicio: str
    periodo_fim: str
    uf: str
    ramo_mei: str
    total_contratacoes: int
    valor_total: float
    valor_maximo: float
    data_atualizacao: str

    def to_mongo_dict(self) -> dict[str, Any]:
        return self.model_dump(mode="json")


class GoldFaixaValor(BaseModel):
    """Agregação por faixa de valor (gold_faixa_de_valor)."""

    periodo_inicio: str
    periodo_fim: str
    uf: str
    faixa_valor: str
    total_contratacoes: int
    valor_total: float
    data_atualizacao: str

    def to_mongo_dict(self) -> dict[str, Any]:
        return self.model_dump(mode="json")


class GoldSituacao(BaseModel):
    """Agregação por situação (gold_situacao)."""

    periodo_inicio: str
    periodo_fim: str
    uf: str
    situacao_nome: str
    total_contratacoes: int
    valor_total: float
    data_atualizacao: str

    def to_mongo_dict(self) -> dict[str, Any]:
        return self.model_dump(mode="json")


class GoldPorMes(BaseModel):
    """Série temporal mensal (gold_por_mes)."""

    ano: int
    mes: int
    uf: str
    total_contratacoes: int
    valor_total: float
    orgaos_distintos: int
    data_atualizacao: str

    def to_mongo_dict(self) -> dict[str, Any]:
        return self.model_dump(mode="json")


class ResultadoGold(BaseModel):
    """Contém todas as agregações produzidas pelo build_gold."""

    gold_area_de_servico: list[GoldAreaServico] = Field(default_factory=list)
    gold_estado: list[GoldEstado] = Field(default_factory=list)
    gold_faixa_de_valor: list[GoldFaixaValor] = Field(default_factory=list)
    gold_situacao: list[GoldSituacao] = Field(default_factory=list)
    gold_por_mes: list[GoldPorMes] = Field(default_factory=list)


# ---------------------------------------------------------------------------
# MCP / Chatbot — modelos de request e response
# ---------------------------------------------------------------------------


class FiltroContratacao(BaseModel):
    """Filtros para busca de contratações na camada Silver."""

    uf: str | None = None
    data_inicial: str | None = None
    data_final: str | None = None
    texto_objeto: str | None = None
    ramo_mei: RamoMEI | None = None
    limite: int = Field(10, ge=1, le=50)

    @field_validator("uf", mode="before")
    @classmethod
    def uppercase_uf(cls, v: Any) -> str | None:
        return v.upper() if isinstance(v, str) else v


class FiltroAgregacao(BaseModel):
    """Filtros comuns para queries de agregação (estado, ramo, faixa, situação)."""

    uf: str | None = None
    periodo: str | None = None
    limite: int = Field(27, ge=1, le=500)

    @field_validator("uf", mode="before")
    @classmethod
    def uppercase_uf(cls, v: Any) -> str | None:
        return v.upper() if isinstance(v, str) else v


class FiltroEvolucao(BaseModel):
    """Filtros para a evolução mensal."""

    uf: str | None = None
    ano: int | None = None
    limite: int = Field(50, ge=1, le=500)

    @field_validator("uf", mode="before")
    @classmethod
    def uppercase_uf(cls, v: Any) -> str | None:
        return v.upper() if isinstance(v, str) else v


class FiltroTopOrgaos(BaseModel):
    """Filtros para o ranking de órgãos contratantes."""

    uf: str | None = None
    limite: int = Field(10, ge=1, le=100)

    @field_validator("uf", mode="before")
    @classmethod
    def uppercase_uf(cls, v: Any) -> str | None:
        return v.upper() if isinstance(v, str) else v


# ---------------------------------------------------------------------------
# Resultado de inserção no MongoDB
# ---------------------------------------------------------------------------


class ResultadoInsercao(BaseModel):
    """Resultado de uma operação de upsert no MongoDB."""

    inseridos: int = 0
    atualizados: int = 0
    erros: int = 0
