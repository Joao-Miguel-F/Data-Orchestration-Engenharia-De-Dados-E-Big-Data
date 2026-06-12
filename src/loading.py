"""
Módulo de persistência no MongoDB Atlas.
Implementado com classe Repository orientada a objetos e modelos Pydantic.
"""

from __future__ import annotations

import logging
from typing import Any

import certifi
from pymongo import ASCENDING, MongoClient
from pymongo.collection import Collection

from src.config import Settings, get_settings
from src.models import (
    ContratacaoProcessada,
    GoldAreaServico,
    GoldEstado,
    GoldFaixaValor,
    GoldPorMes,
    GoldSituacao,
    ResultadoGold,
    ResultadoInsercao,
)

log = logging.getLogger(__name__)

# Chaves de upsert por coleção Gold
_GOLD_UPSERT_KEYS: dict[str, list[str]] = {
    "gold_area_de_servico": ["periodo_inicio", "periodo_fim", "uf", "ramo_mei"],
    "gold_estado": ["periodo_inicio", "periodo_fim", "uf"],
    "gold_faixa_de_valor": ["periodo_inicio", "periodo_fim", "uf", "faixa_valor"],
    "gold_situacao": ["periodo_inicio", "periodo_fim", "uf", "situacao_nome"],
    "gold_por_mes": ["uf", "ano", "mes"],
}


def _fmt_data(data: str) -> str:
    """Converte YYYYMMDD → YYYY-MM-DD."""
    if len(data) == 8:
        return f"{data[:4]}-{data[4:6]}-{data[6:]}"
    return data


def _json_safe(obj: Any) -> Any:
    """Remove _id e serializa tipos especiais do MongoDB."""
    if isinstance(obj, dict):
        return {k: _json_safe(v) for k, v in obj.items() if k != "_id"}
    if isinstance(obj, list):
        return [_json_safe(i) for i in obj]
    if hasattr(obj, "isoformat"):
        return obj.isoformat()
    return obj


class PNCPRepository:
    """
    Repositório central para todas as operações de leitura e escrita no MongoDB.

    Gerencia a conexão de forma lazy (conecta apenas quando necessário)
    e expõe métodos tipados para cada operação do pipeline.
    """

    def __init__(self, settings: Settings | None = None) -> None:
        self._settings = settings or get_settings()
        self._client: MongoClient | None = None

    # ------------------------------------------------------------------
    # Gerenciamento de conexão
    # ------------------------------------------------------------------

    @property
    def _db(self):
        if self._client is None:
            self._client = MongoClient(
                self._settings.mongo_uri,
                tlsCAFile=certifi.where(),
            )
            log.info("MongoDB conectado: db=%s", self._settings.mongo_db)
        return self._client[self._settings.mongo_db]

    def ping(self) -> bool:
        """Verifica se a conexão com o MongoDB está ativa."""
        try:
            self._db.client.admin.command("ping")
            return True
        except Exception as exc:
            log.warning("MongoDB ping falhou: %s", exc)
            return False

    def close(self) -> None:
        """Fecha a conexão com o MongoDB."""
        if self._client:
            self._client.close()
            self._client = None
            log.info("Conexão MongoDB encerrada.")

    def __enter__(self) -> "PNCPRepository":
        return self

    def __exit__(self, *_: object) -> None:
        self.close()

    # ------------------------------------------------------------------
    # Camada Bronze (raw)
    # ------------------------------------------------------------------

    def inserir_raw(self, registros: list[dict]) -> ResultadoInsercao:
        """Persiste registros brutos na coleção Bronze com upsert."""
        col: Collection = self._db["contratacoes_raw"]
        col.create_index([("numeroControlePNCP", ASCENDING)], unique=True)

        resultado = ResultadoInsercao()
        for reg in registros:
            try:
                res = col.update_one(
                    {"numeroControlePNCP": reg.get("numeroControlePNCP")},
                    {"$set": reg},
                    upsert=True,
                )
                if res.upserted_id:
                    resultado.inseridos += 1
                elif res.modified_count:
                    resultado.atualizados += 1
            except Exception as exc:
                log.warning("Erro ao inserir raw: %s", exc)
                resultado.erros += 1

        log.info(
            "Bronze → inseridos: %d | atualizados: %d | erros: %d",
            resultado.inseridos,
            resultado.atualizados,
            resultado.erros,
        )
        return resultado

    def buscar_raw_por_periodo(
        self,
        data_inicial: str,
        data_final: str,
        uf: str | None = None,
    ) -> list[dict]:
        """Busca registros brutos por período de publicação."""
        filtro: dict = {
            "dataPublicacaoPncp": {
                "$gte": _fmt_data(data_inicial),
                "$lte": _fmt_data(data_final) + "T23:59:59",
            }
        }
        if uf:
            filtro["unidadeOrgao.ufSigla"] = uf.upper()
        return list(self._db["contratacoes_raw"].find(filtro, {"_id": 0}))

    # ------------------------------------------------------------------
    # Camada Silver (processada)
    # ------------------------------------------------------------------

    def inserir_processados(self, registros: list[ContratacaoProcessada]) -> ResultadoInsercao:
        """Persiste contratações processadas na coleção Silver com upsert."""
        col: Collection = self._db["contratacoes_processadas"]
        col.create_index([("numero_controle_pncp", ASCENDING)], unique=True)

        resultado = ResultadoInsercao()
        for reg in registros:
            try:
                doc = reg.to_mongo_dict()
                res = col.update_one(
                    {"numero_controle_pncp": doc["numero_controle_pncp"]},
                    {"$set": doc},
                    upsert=True,
                )
                if res.upserted_id:
                    resultado.inseridos += 1
                elif res.modified_count:
                    resultado.atualizados += 1
            except Exception as exc:
                log.warning("Erro ao inserir processado: %s", exc)
                resultado.erros += 1

        log.info(
            "Silver → inseridos: %d | atualizados: %d | erros: %d",
            resultado.inseridos,
            resultado.atualizados,
            resultado.erros,
        )
        return resultado

    def buscar_processados_por_periodo(
        self,
        data_inicial: str,
        data_final: str,
    ) -> list[dict]:
        """Busca contratações processadas por período."""
        filtro = {
            "data_publicacao_pncp": {
                "$gte": _fmt_data(data_inicial),
                "$lte": _fmt_data(data_final) + "T23:59:59",
            }
        }
        return list(self._db["contratacoes_processadas"].find(filtro, {"_id": 0}))

    # ------------------------------------------------------------------
    # Camada Gold (agregações)
    # ------------------------------------------------------------------

    def salvar_gold(self, resultado: ResultadoGold) -> dict[str, ResultadoInsercao]:
        """Persiste todas as coleções Gold a partir de um ResultadoGold."""
        resumo: dict[str, ResultadoInsercao] = {}

        mapa: dict[str, list] = {
            "gold_area_de_servico": resultado.gold_area_de_servico,
            "gold_estado": resultado.gold_estado,
            "gold_faixa_de_valor": resultado.gold_faixa_de_valor,
            "gold_situacao": resultado.gold_situacao,
            "gold_por_mes": resultado.gold_por_mes,
        }

        for nome_colecao, registros in mapa.items():
            resumo[nome_colecao] = self._upsert_gold_colecao(
                nome_colecao=nome_colecao,
                registros=[r.to_mongo_dict() for r in registros],
                chaves=_GOLD_UPSERT_KEYS[nome_colecao],
            )

        return resumo

    def _upsert_gold_colecao(
        self,
        nome_colecao: str,
        registros: list[dict],
        chaves: list[str],
    ) -> ResultadoInsercao:
        """Executa upsert em uma coleção Gold."""
        col: Collection = self._db[nome_colecao]
        col.create_index([(campo, ASCENDING) for campo in chaves], unique=True)

        resultado = ResultadoInsercao()
        for reg in registros:
            try:
                filtro = {k: reg[k] for k in chaves}
                res = col.update_one(filtro, {"$set": reg}, upsert=True)
                if res.upserted_id:
                    resultado.inseridos += 1
                elif res.modified_count:
                    resultado.atualizados += 1
            except Exception as exc:
                log.warning("Erro ao fazer upsert em %s: %s", nome_colecao, exc)
                resultado.erros += 1

        log.info(
            "%s → inseridos: %d | atualizados: %d | erros: %d",
            nome_colecao,
            resultado.inseridos,
            resultado.atualizados,
            resultado.erros,
        )
        return resultado

    # ------------------------------------------------------------------
    # Utilitários de consulta (usados pelo MCP Server)
    # ------------------------------------------------------------------

    def contar(self, colecao: str) -> int:
        """Conta documentos em uma coleção."""
        return self._db[colecao].count_documents({})

    def buscar_contratacoes(
        self,
        uf: str | None = None,
        data_inicial: str | None = None,
        data_final: str | None = None,
        texto_objeto: str | None = None,
        ramo_mei: str | None = None,
        limite: int = 10,
    ) -> list[dict]:
        """Busca contratações na Silver com filtros opcionais."""
        filtro: dict = {}
        if uf:
            filtro["uf"] = uf.upper()
        if data_inicial and data_final:
            filtro["data_publicacao_pncp"] = {
                "$gte": _fmt_data(data_inicial),
                "$lte": _fmt_data(data_final) + "T23:59:59",
            }
        if texto_objeto:
            filtro["objeto_compra"] = {"$regex": texto_objeto, "$options": "i"}
        if ramo_mei:
            filtro["ramo_mei"] = ramo_mei

        docs = list(
            self._db["contratacoes_processadas"]
            .find(filtro, {"_id": 0})
            .limit(min(limite, 50))
        )
        return [_json_safe(d) for d in docs]

    def resumo_por_estado(
        self,
        periodo: str | None = None,
        uf: str | None = None,
        limite: int = 27,
    ) -> list[dict]:
        filtro: dict = {}
        if periodo:
            filtro["periodo"] = periodo
        if uf:
            filtro["uf"] = uf.upper()
        docs = list(
            self._db["gold_estado"]
            .find(filtro, {"_id": 0})
            .sort("total_contratacoes", -1)
            .limit(limite)
        )
        return [_json_safe(d) for d in docs]

    def resumo_por_ramo_mei(
        self,
        uf: str | None = None,
        periodo: str | None = None,
    ) -> list[dict]:
        from pymongo import DESCENDING

        filtro: dict = {}
        if uf:
            filtro["uf"] = uf.upper()
        if periodo:
            filtro["periodo"] = periodo

        pipeline = [
            {"$match": filtro},
            {
                "$group": {
                    "_id": "$ramo_mei",
                    "total_contratacoes": {"$sum": "$total_contratacoes"},
                    "valor_total": {"$sum": "$valor_total"},
                }
            },
            {"$sort": {"total_contratacoes": -1}},
        ]
        return [
            {
                "ramo_mei": d["_id"],
                "total_contratacoes": d["total_contratacoes"],
                "valor_total": round(d["valor_total"], 2),
            }
            for d in self._db["gold_area_de_servico"].aggregate(pipeline)
        ]

    def resumo_por_faixa_valor(
        self,
        uf: str | None = None,
        periodo: str | None = None,
    ) -> list[dict]:
        filtro: dict = {}
        if uf:
            filtro["uf"] = uf.upper()
        if periodo:
            filtro["periodo"] = periodo

        pipeline = [
            {"$match": filtro},
            {
                "$group": {
                    "_id": "$faixa_valor",
                    "total_contratacoes": {"$sum": "$total_contratacoes"},
                    "valor_total": {"$sum": "$valor_total"},
                }
            },
            {"$sort": {"total_contratacoes": -1}},
        ]
        return [
            {
                "faixa_valor": d["_id"],
                "total_contratacoes": d["total_contratacoes"],
                "valor_total": round(d["valor_total"], 2),
            }
            for d in self._db["gold_faixa_de_valor"].aggregate(pipeline)
        ]

    def resumo_por_situacao(
        self,
        uf: str | None = None,
        periodo: str | None = None,
    ) -> list[dict]:
        filtro: dict = {}
        if uf:
            filtro["uf"] = uf.upper()
        if periodo:
            filtro["periodo"] = periodo

        pipeline = [
            {"$match": filtro},
            {
                "$group": {
                    "_id": "$situacao_nome",
                    "total_contratacoes": {"$sum": "$total_contratacoes"},
                    "valor_total": {"$sum": "$valor_total"},
                }
            },
            {"$sort": {"total_contratacoes": -1}},
        ]
        return [
            {
                "situacao": d["_id"],
                "total_contratacoes": d["total_contratacoes"],
                "valor_total": round(d["valor_total"], 2),
            }
            for d in self._db["gold_situacao"].aggregate(pipeline)
        ]

    def evolucao_mensal(
        self,
        uf: str | None = None,
        ano: int | None = None,
        limite: int = 50,
    ) -> list[dict]:
        filtro: dict = {}
        if uf:
            filtro["uf"] = uf.upper()
        if ano:
            filtro["ano"] = ano
        docs = list(
            self._db["gold_por_mes"]
            .find(filtro, {"_id": 0})
            .sort([("ano", 1), ("mes", 1)])
            .limit(limite)
        )
        return [_json_safe(d) for d in docs]

    def top_orgaos_contratantes(
        self,
        uf: str | None = None,
        limite: int = 10,
    ) -> list[dict]:
        filtro: dict = {}
        if uf:
            filtro["uf"] = uf.upper()

        pipeline = [
            {"$match": filtro},
            {
                "$group": {
                    "_id": {
                        "cnpj": "$cnpj_orgao",
                        "razao_social": "$razao_social",
                        "uf": "$uf",
                    },
                    "total_contratacoes": {"$sum": 1},
                    "valor_total": {"$sum": "$valor_total_estimado"},
                }
            },
            {"$sort": {"total_contratacoes": -1}},
            {"$limit": limite},
        ]
        return [
            {
                "razao_social": d["_id"].get("razao_social", "N/A"),
                "cnpj": d["_id"].get("cnpj", "N/A"),
                "uf": d["_id"].get("uf", "N/A"),
                "total_contratacoes": d["total_contratacoes"],
                "valor_total": round(d.get("valor_total") or 0, 2),
            }
            for d in self._db["contratacoes_processadas"].aggregate(pipeline)
        ]

    def estatisticas_gerais(self) -> dict:
        from datetime import datetime, timezone

        raw = self.contar("contratacoes_raw")
        silver = self.contar("contratacoes_processadas")
        gold_colecoes = {nome: self.contar(nome) for nome in _GOLD_UPSERT_KEYS}

        top = list(
            self._db["contratacoes_processadas"]
            .find({}, {"_id": 0, "valor_total_estimado": 1, "objeto_compra": 1, "uf": 1})
            .sort("valor_total_estimado", -1)
            .limit(1)
        )
        ultima = self._db["contratacoes_processadas"].find_one(
            {}, {"_id": 0, "data_coleta": 1}, sort=[("data_coleta", -1)]
        )

        return {
            "camada_bronze_raw": raw,
            "camada_silver_processadas": silver,
            "camada_gold": gold_colecoes,
            "maior_contratacao": _json_safe(top[0]) if top else None,
            "ultima_atualizacao": _json_safe(ultima.get("data_coleta")) if ultima else None,
            "timestamp_consulta": datetime.now(timezone.utc).isoformat(),
        }
