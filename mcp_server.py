"""
Servidor MCP para o pipeline PNCP.
Expõe ferramentas para consultar dados do MongoDB via protocolo stdio.
Implementado com classes orientadas a objetos e validação Pydantic.

Requisitos:
    pip install mcp pymongo certifi pydantic pydantic-settings python-dotenv
"""

from __future__ import annotations

import asyncio
import json
import logging
from typing import Any

from mcp.server import Server
from mcp.server.stdio import stdio_server
from mcp.types import CallToolResult, TextContent, Tool

from src.config import get_settings
from src.loading import PNCPRepository
from src.models import (
    FiltroAgregacao,
    FiltroContratacao,
    FiltroEvolucao,
    FiltroTopOrgaos,
)

log = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# ToolRegistry — catálogo de ferramentas MCP
# ---------------------------------------------------------------------------


class ToolRegistry:
    """Define e retorna as ferramentas MCP disponíveis."""

    @staticmethod
    def get_tools() -> list[Tool]:
        return [
            Tool(
                name="contar_registros",
                description=(
                    "Conta o total de documentos em uma coleção do MongoDB do projeto PNCP. "
                    "Coleções disponíveis: contratacoes_raw, contratacoes_processadas, "
                    "gold_area_de_servico, gold_estado, gold_faixa_de_valor, gold_situacao, gold_por_mes."
                ),
                inputSchema={
                    "type": "object",
                    "properties": {
                        "colecao": {
                            "type": "string",
                            "description": "Nome da coleção MongoDB a ser consultada.",
                        }
                    },
                    "required": ["colecao"],
                },
            ),
            Tool(
                name="resumo_por_estado",
                description=(
                    "Retorna o resumo de contratações por estado (UF) para um período. "
                    "Inclui total de contratações, valor total e órgãos distintos."
                ),
                inputSchema={
                    "type": "object",
                    "properties": {
                        "periodo": {
                            "type": "string",
                            "description": "Período no formato YYYYMMDD_YYYYMMDD. Deixe vazio para todos.",
                        },
                        "uf": {
                            "type": "string",
                            "description": "Sigla do estado (ex: SP). Deixe vazio para todos.",
                        },
                        "limite": {
                            "type": "integer",
                            "description": "Número máximo de registros (padrão: 27).",
                            "default": 27,
                        },
                    },
                    "required": [],
                },
            ),
            Tool(
                name="resumo_por_ramo_mei",
                description=(
                    "Retorna o total de contratações e valor por ramo MEI: "
                    "Obras, TI, Serviços, Compras, Outros."
                ),
                inputSchema={
                    "type": "object",
                    "properties": {
                        "uf": {"type": "string", "description": "Sigla do estado. Deixe vazio para todos."},
                        "periodo": {"type": "string", "description": "Período no formato YYYYMMDD_YYYYMMDD."},
                    },
                    "required": [],
                },
            ),
            Tool(
                name="resumo_por_faixa_valor",
                description=(
                    "Retorna a distribuição de contratações por faixa de valor. "
                    "Faixas: Ate R$17.600 / R$17.601 a R$80.000 / R$80.001 a R$500.000 / Acima de R$500.000."
                ),
                inputSchema={
                    "type": "object",
                    "properties": {
                        "uf": {"type": "string", "description": "Sigla do estado."},
                        "periodo": {"type": "string", "description": "Período no formato YYYYMMDD_YYYYMMDD."},
                    },
                    "required": [],
                },
            ),
            Tool(
                name="resumo_por_situacao",
                description="Retorna a distribuição por situação da contratação.",
                inputSchema={
                    "type": "object",
                    "properties": {
                        "uf": {"type": "string", "description": "Sigla do estado."},
                        "periodo": {"type": "string", "description": "Período no formato YYYYMMDD_YYYYMMDD."},
                    },
                    "required": [],
                },
            ),
            Tool(
                name="evolucao_mensal",
                description=(
                    "Retorna a evolução mensal de contratações por UF. "
                    "Útil para analisar tendências ao longo do tempo."
                ),
                inputSchema={
                    "type": "object",
                    "properties": {
                        "uf": {"type": "string", "description": "Sigla do estado."},
                        "ano": {"type": "integer", "description": "Ano de referência (ex: 2026)."},
                        "limite": {"type": "integer", "description": "Máximo de registros (padrão: 50).", "default": 50},
                    },
                    "required": [],
                },
            ),
            Tool(
                name="buscar_contratacoes",
                description=(
                    "Busca contratações na camada Silver com filtros por UF, "
                    "período, texto no objeto da compra e ramo MEI."
                ),
                inputSchema={
                    "type": "object",
                    "properties": {
                        "uf": {"type": "string"},
                        "data_inicial": {"type": "string", "description": "YYYYMMDD"},
                        "data_final": {"type": "string", "description": "YYYYMMDD"},
                        "texto_objeto": {"type": "string", "description": "Busca parcial no objeto_compra."},
                        "ramo_mei": {"type": "string", "description": "Obras, TI, Serviços, Compras, Outros."},
                        "limite": {"type": "integer", "default": 10},
                    },
                    "required": [],
                },
            ),
            Tool(
                name="top_orgaos_contratantes",
                description="Retorna os órgãos que mais realizaram contratações, com valor total.",
                inputSchema={
                    "type": "object",
                    "properties": {
                        "uf": {"type": "string"},
                        "limite": {"type": "integer", "default": 10},
                    },
                    "required": [],
                },
            ),
            Tool(
                name="estatisticas_gerais",
                description=(
                    "Retorna painel geral com totais de cada camada do pipeline, "
                    "maior contratação e data da última atualização."
                ),
                inputSchema={"type": "object", "properties": {}, "required": []},
            ),
        ]


# ---------------------------------------------------------------------------
# MCPToolHandler — lógica de execução de cada ferramenta
# ---------------------------------------------------------------------------


class MCPToolHandler:
    """
    Executa as ferramentas MCP, validando inputs com Pydantic
    e delegando as queries ao PNCPRepository.
    """

    def __init__(self, repository: PNCPRepository) -> None:
        self._repo = repository

    def dispatch(self, name: str, arguments: dict) -> Any:
        """Roteia a chamada para o método correto e retorna o resultado."""
        handlers = {
            "contar_registros": self._contar_registros,
            "resumo_por_estado": self._resumo_por_estado,
            "resumo_por_ramo_mei": self._resumo_por_ramo_mei,
            "resumo_por_faixa_valor": self._resumo_por_faixa_valor,
            "resumo_por_situacao": self._resumo_por_situacao,
            "evolucao_mensal": self._evolucao_mensal,
            "buscar_contratacoes": self._buscar_contratacoes,
            "top_orgaos_contratantes": self._top_orgaos_contratantes,
            "estatisticas_gerais": self._estatisticas_gerais,
        }
        handler = handlers.get(name)
        if handler is None:
            return {"erro": f"Ferramenta desconhecida: {name}"}
        return handler(arguments)

    def _contar_registros(self, args: dict) -> dict:
        colecao = args["colecao"]
        return {"colecao": colecao, "total": self._repo.contar(colecao)}

    def _resumo_por_estado(self, args: dict) -> dict:
        filtro = FiltroAgregacao.model_validate(args)
        dados = self._repo.resumo_por_estado(
            periodo=filtro.periodo,
            uf=filtro.uf,
            limite=filtro.limite,
        )
        return {"total_estados": len(dados), "dados": dados}

    def _resumo_por_ramo_mei(self, args: dict) -> dict:
        filtro = FiltroAgregacao.model_validate(args)
        return {"dados": self._repo.resumo_por_ramo_mei(uf=filtro.uf, periodo=filtro.periodo)}

    def _resumo_por_faixa_valor(self, args: dict) -> dict:
        filtro = FiltroAgregacao.model_validate(args)
        return {"dados": self._repo.resumo_por_faixa_valor(uf=filtro.uf, periodo=filtro.periodo)}

    def _resumo_por_situacao(self, args: dict) -> dict:
        filtro = FiltroAgregacao.model_validate(args)
        return {"dados": self._repo.resumo_por_situacao(uf=filtro.uf, periodo=filtro.periodo)}

    def _evolucao_mensal(self, args: dict) -> dict:
        filtro = FiltroEvolucao.model_validate(args)
        dados = self._repo.evolucao_mensal(uf=filtro.uf, ano=filtro.ano, limite=filtro.limite)
        return {"total_registros": len(dados), "dados": dados}

    def _buscar_contratacoes(self, args: dict) -> dict:
        filtro = FiltroContratacao.model_validate(args)
        contratacoes = self._repo.buscar_contratacoes(
            uf=filtro.uf,
            data_inicial=filtro.data_inicial,
            data_final=filtro.data_final,
            texto_objeto=filtro.texto_objeto,
            ramo_mei=filtro.ramo_mei.value if filtro.ramo_mei else None,
            limite=filtro.limite,
        )
        return {"total_retornado": len(contratacoes), "contratacoes": contratacoes}

    def _top_orgaos_contratantes(self, args: dict) -> dict:
        filtro = FiltroTopOrgaos.model_validate(args)
        return {"dados": self._repo.top_orgaos_contratantes(uf=filtro.uf, limite=filtro.limite)}

    def _estatisticas_gerais(self, _args: dict) -> dict:
        return self._repo.estatisticas_gerais()


# ---------------------------------------------------------------------------
# Servidor MCP — montagem e ponto de entrada
# ---------------------------------------------------------------------------


def build_mcp_server() -> Server:
    """Constrói e configura o servidor MCP com as ferramentas e handlers."""
    settings = get_settings()
    repository = PNCPRepository(settings)
    handler = MCPToolHandler(repository)
    registry = ToolRegistry()

    server = Server("pncp-mcp-server")

    @server.list_tools()
    async def list_tools() -> list[Tool]:
        return registry.get_tools()

    @server.call_tool()
    async def call_tool(name: str, arguments: dict) -> CallToolResult:
        try:
            result = handler.dispatch(name, arguments)
            return CallToolResult(
                content=[
                    TextContent(
                        type="text",
                        text=json.dumps(result, ensure_ascii=False, indent=2),
                    )
                ]
            )
        except Exception as exc:
            log.error("Erro ao executar ferramenta '%s': %s", name, exc)
            return CallToolResult(
                content=[TextContent(type="text", text=f"Erro ao executar '{name}': {exc}")]
            )

    return server


async def main() -> None:
    server = build_mcp_server()
    async with stdio_server() as (read_stream, write_stream):
        await server.run(
            read_stream,
            write_stream,
            server.create_initialization_options(),
        )


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    asyncio.run(main())
