"""
Módulo de processamento e transformação de dados do pipeline PNCP.
Implementado com classes orientadas a objetos, Spark e modelos Pydantic.
"""

from __future__ import annotations

import json
import logging
import os
import tempfile
from datetime import datetime, timezone

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType

from src.config import Settings, get_settings
from src.models import (
    ContratacaoProcessada,
    GoldAreaServico,
    GoldEstado,
    GoldFaixaValor,
    GoldPorMes,
    GoldSituacao,
    RamoMEI,
    ResultadoGold,
)

log = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# SparkSessionFactory
# ---------------------------------------------------------------------------


class SparkSessionFactory:
    """
    Fábrica responsável por criar e reutilizar a SparkSession.
    Segue o padrão Singleton para evitar múltiplas instâncias.
    """

    _instance: SparkSession | None = None

    @classmethod
    def get_or_create(cls, settings: Settings | None = None) -> SparkSession:
        """Retorna a SparkSession existente ou cria uma nova."""
        if cls._instance is not None:
            return cls._instance

        s = settings or get_settings()
        spark = (
            SparkSession.builder
            .appName(s.spark_app_name)
            .master("local[*]")
            .config("spark.sql.shuffle.partitions", str(s.spark_shuffle_partitions))
            .config("spark.driver.memory", s.spark_driver_memory)
            .config("spark.sql.debug.maxToStringFields", "50")
            .getOrCreate()
        )
        spark.sparkContext.setLogLevel("ERROR")
        cls._instance = spark
        log.info("SparkSession criada: app=%s", s.spark_app_name)
        return spark

    @classmethod
    def stop(cls) -> None:
        """Encerra a SparkSession ativa."""
        if cls._instance:
            cls._instance.stop()
            cls._instance = None
            log.info("SparkSession encerrada.")


# ---------------------------------------------------------------------------
# DataFrameLoader
# ---------------------------------------------------------------------------


class DataFrameLoader:
    """Carrega listas de dicionários em DataFrames Spark via arquivo JSON temporário."""

    def __init__(self, spark: SparkSession) -> None:
        self._spark = spark

    def from_records(self, records: list[dict]) -> DataFrame:
        """Converte uma lista de dicts em DataFrame Spark."""
        with tempfile.NamedTemporaryFile(
            mode="w", suffix=".json", delete=False, encoding="utf-8"
        ) as f:
            json.dump(records, f, ensure_ascii=False)
            tmp_path = f.name

        try:
            df = self._spark.read.option("multiline", "true").json(tmp_path)
            df.cache().count()
            return df
        finally:
            os.unlink(tmp_path)


# ---------------------------------------------------------------------------
# SilverTransformer
# ---------------------------------------------------------------------------


class SilverTransformer:
    """
    Aplica as transformações da camada Bronze → Silver:
    - Flatten dos campos aninhados
    - Classificação por ramo MEI
    - Deduplicação
    - Adição da data de coleta
    """

    # Palavras-chave para classificação de ramo MEI
    _RAMO_PATTERNS: dict[str, str] = {
        RamoMEI.OBRAS: r"obra|constru|reforma|paviment|calçament|edificaç",
        RamoMEI.TI: r"software|sistema|tecnologia|informátic|ti |suporte técnico|hardware",
        RamoMEI.SERVICOS: r"serviç|manutenç|limpeza|vigilânc|conservaç|lavanderia|portaria|copeira",
        RamoMEI.COMPRAS: r"aquisiç|forneciment|material|equipament|produto|compra|item|insumo",
    }

    def transform(self, df: DataFrame) -> DataFrame:
        """Executa o pipeline completo de transformação Silver."""
        return (
            df
            .transform(self._flatten_and_select)
            .transform(self._classify_ramo_mei)
            .transform(self._deduplicate)
            .transform(self._add_data_coleta)
        )

    def to_pydantic_list(self, df: DataFrame) -> list[ContratacaoProcessada]:
        """Converte DataFrame Silver em lista de modelos Pydantic."""
        records: list[ContratacaoProcessada] = []
        for row in df.collect():
            row_dict = row.asDict()
            try:
                records.append(ContratacaoProcessada.model_validate(row_dict))
            except Exception as exc:
                log.debug("Registro Silver inválido: %s — %s", row_dict.get("numero_controle_pncp"), exc)
        return records

    # ------------------------------------------------------------------
    # Transformações privadas (como métodos, não funções soltas)
    # ------------------------------------------------------------------

    @staticmethod
    def _flatten_and_select(df: DataFrame) -> DataFrame:
        return df.select(
            F.col("numeroControlePNCP").alias("numero_controle_pncp"),
            F.col("orgaoEntidade.cnpj").alias("cnpj_orgao"),
            F.col("orgaoEntidade.razaoSocial").alias("razao_social"),
            F.col("unidadeOrgao.municipioNome").alias("municipio_nome"),
            F.col("unidadeOrgao.ufSigla").alias("uf"),
            F.col("dataPublicacaoPncp").alias("data_publicacao_pncp"),
            F.col("anoCompra").alias("ano_compra"),
            F.col("objetoCompra").alias("objeto_compra"),
            F.col("modalidadeId").alias("modalidade_id"),
            F.col("modalidadeNome").alias("modalidade_nome"),
            F.col("situacaoCompraId").alias("situacao_id"),
            F.col("situacaoCompraNome").alias("situacao_nome"),
            F.col("valorTotalEstimado").cast(DoubleType()).alias("valor_total_estimado"),
        )

    @classmethod
    def _classify_ramo_mei(cls, df: DataFrame) -> DataFrame:
        objeto = F.lower(F.col("objeto_compra"))
        return df.withColumn(
            "ramo_mei",
            F.when(objeto.rlike(cls._RAMO_PATTERNS[RamoMEI.OBRAS]), RamoMEI.OBRAS.value)
             .when(objeto.rlike(cls._RAMO_PATTERNS[RamoMEI.TI]), RamoMEI.TI.value)
             .when(objeto.rlike(cls._RAMO_PATTERNS[RamoMEI.SERVICOS]), RamoMEI.SERVICOS.value)
             .when(objeto.rlike(cls._RAMO_PATTERNS[RamoMEI.COMPRAS]), RamoMEI.COMPRAS.value)
             .otherwise(RamoMEI.OUTROS.value),
        )

    @staticmethod
    def _deduplicate(df: DataFrame) -> DataFrame:
        return df.dropDuplicates(["numero_controle_pncp"])

    @staticmethod
    def _add_data_coleta(df: DataFrame) -> DataFrame:
        return df.withColumn("data_coleta", F.current_timestamp())


# ---------------------------------------------------------------------------
# GoldBuilder
# ---------------------------------------------------------------------------


class GoldBuilder:
    """
    Constrói as agregações da camada Gold a partir de dados Silver.
    Cada método retorna uma lista de modelos Pydantic tipados.
    """

    def build_all(
        self,
        df: DataFrame,
        periodo_inicio: str,
        periodo_fim: str,
    ) -> ResultadoGold:
        """Executa todas as agregações e retorna um ResultadoGold."""
        df.cache()
        try:
            return ResultadoGold(
                gold_area_de_servico=self._agregar_por_area(df, periodo_inicio, periodo_fim),
                gold_estado=self._agregar_por_estado(df, periodo_inicio, periodo_fim),
                gold_faixa_de_valor=self._agregar_por_faixa(df, periodo_inicio, periodo_fim),
                gold_situacao=self._agregar_por_situacao(df, periodo_inicio, periodo_fim),
                gold_por_mes=self._agregar_por_mes(df),
            )
        finally:
            df.unpersist()

    # ------------------------------------------------------------------
    # Agregações privadas
    # ------------------------------------------------------------------

    @staticmethod
    def _ts() -> str:
        return datetime.now(timezone.utc).isoformat()

    def _agregar_por_area(
        self, df: DataFrame, periodo_inicio: str, periodo_fim: str
    ) -> list[GoldAreaServico]:
        ts = self._ts()
        rows = (
            df.groupBy("uf", "ramo_mei")
            .agg(
                F.count("*").alias("total_contratacoes"),
                F.sum("valor_total_estimado").alias("valor_total"),
                F.max("valor_total_estimado").alias("valor_maximo"),
            )
            .orderBy("uf", F.desc("total_contratacoes"))
            .collect()
        )
        return [
            GoldAreaServico(
                periodo_inicio=periodo_inicio,
                periodo_fim=periodo_fim,
                uf=row["uf"],
                ramo_mei=row["ramo_mei"],
                total_contratacoes=row["total_contratacoes"],
                valor_total=float(row["valor_total"] or 0),
                valor_maximo=float(row["valor_maximo"] or 0),
                data_atualizacao=ts,
            )
            for row in rows
        ]

    def _agregar_por_estado(
        self, df: DataFrame, periodo_inicio: str, periodo_fim: str
    ) -> list[GoldEstado]:
        ts = self._ts()
        rows = (
            df.groupBy("uf")
            .agg(
                F.count("*").alias("total_contratacoes"),
                F.sum("valor_total_estimado").alias("valor_total"),
                F.countDistinct("cnpj_orgao").alias("orgaos_distintos"),
            )
            .orderBy(F.desc("total_contratacoes"))
            .collect()
        )
        return [
            GoldEstado(
                periodo_inicio=periodo_inicio,
                periodo_fim=periodo_fim,
                uf=row["uf"],
                total_contratacoes=row["total_contratacoes"],
                valor_total=float(row["valor_total"] or 0),
                orgaos_distintos=row["orgaos_distintos"],
                data_atualizacao=ts,
            )
            for row in rows
        ]

    def _agregar_por_faixa(
        self, df: DataFrame, periodo_inicio: str, periodo_fim: str
    ) -> list[GoldFaixaValor]:
        ts = self._ts()
        df_faixa = df.withColumn(
            "faixa_valor",
            F.when(F.col("valor_total_estimado").isNull(), "Sem valor informado")
             .when(F.col("valor_total_estimado") <= 17600, "Ate R$17.600")
             .when(F.col("valor_total_estimado") <= 80000, "R$17.601 a R$80.000")
             .when(F.col("valor_total_estimado") <= 500000, "R$80.001 a R$500.000")
             .otherwise("Acima de R$500.000"),
        )
        rows = (
            df_faixa.groupBy("uf", "faixa_valor")
            .agg(
                F.count("*").alias("total_contratacoes"),
                F.sum("valor_total_estimado").alias("valor_total"),
            )
            .orderBy("uf", "faixa_valor")
            .collect()
        )
        return [
            GoldFaixaValor(
                periodo_inicio=periodo_inicio,
                periodo_fim=periodo_fim,
                uf=row["uf"],
                faixa_valor=row["faixa_valor"],
                total_contratacoes=row["total_contratacoes"],
                valor_total=float(row["valor_total"] or 0),
                data_atualizacao=ts,
            )
            for row in rows
        ]

    def _agregar_por_situacao(
        self, df: DataFrame, periodo_inicio: str, periodo_fim: str
    ) -> list[GoldSituacao]:
        ts = self._ts()
        rows = (
            df.groupBy("uf", "situacao_nome")
            .agg(
                F.count("*").alias("total_contratacoes"),
                F.sum("valor_total_estimado").alias("valor_total"),
            )
            .orderBy("uf", F.desc("total_contratacoes"))
            .collect()
        )
        return [
            GoldSituacao(
                periodo_inicio=periodo_inicio,
                periodo_fim=periodo_fim,
                uf=row["uf"],
                situacao_nome=row["situacao_nome"],
                total_contratacoes=row["total_contratacoes"],
                valor_total=float(row["valor_total"] or 0),
                data_atualizacao=ts,
            )
            for row in rows
        ]

    def _agregar_por_mes(self, df: DataFrame) -> list[GoldPorMes]:
        ts = self._ts()
        rows = (
            df.withColumn("ano", F.col("ano_compra").cast("int"))
            .withColumn("mes", F.month(F.to_date(F.col("data_publicacao_pncp"))))
            .groupBy("uf", "ano", "mes")
            .agg(
                F.count("*").alias("total_contratacoes"),
                F.sum("valor_total_estimado").alias("valor_total"),
                F.countDistinct("cnpj_orgao").alias("orgaos_distintos"),
            )
            .orderBy("uf", "ano", "mes")
            .collect()
        )
        return [
            GoldPorMes(
                ano=row["ano"],
                mes=row["mes"],
                uf=row["uf"],
                total_contratacoes=row["total_contratacoes"],
                valor_total=float(row["valor_total"] or 0),
                orgaos_distintos=row["orgaos_distintos"],
                data_atualizacao=ts,
            )
            for row in rows
        ]
