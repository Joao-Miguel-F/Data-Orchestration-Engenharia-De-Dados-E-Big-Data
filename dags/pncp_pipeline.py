"""
DAG do Airflow para o pipeline PNCP.
Orquestra as três camadas: Bronze → Silver → Gold.
Utiliza as classes OOP de src/ para todas as operações.
"""

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator


# ---------------------------------------------------------------------------
# Funções das tasks (importam as classes OOP internamente para compatibilidade
# com o ambiente do Airflow, evitando imports no escopo global do DAG)
# ---------------------------------------------------------------------------


def ingest_bronze(data_interval_start, data_interval_end, **kwargs) -> None:
    """Task Bronze: coleta paginada da API PNCP e persiste no MongoDB."""
    from src.ingestion import PNCPIngestionClient
    from src.loading import PNCPRepository

    di = data_interval_start.strftime("%Y%m%d")
    data_final = data_interval_end.strftime("%Y%m%d")

    with PNCPIngestionClient() as client, PNCPRepository() as repo:
        for pagina, total_paginas, registros in client.iter_pages(di, data_final):
            print(f"  [{pagina}/{total_paginas}] {len(registros)} registros coletados")
            if registros:
                # Converte modelos Pydantic de volta para dict para persistência raw
                raw_dicts = [r.model_dump(by_alias=True, mode="json") for r in registros]
                resultado = repo.inserir_raw(raw_dicts)
                print(
                    f"    → inseridos: {resultado.inseridos} | "
                    f"atualizados: {resultado.atualizados} | "
                    f"erros: {resultado.erros}"
                )


def transform_silver(data_interval_start, data_interval_end, **kwargs) -> None:
    """Task Silver: lê do Bronze, transforma e persiste na camada Silver."""
    from src.loading import PNCPRepository
    from src.processing import DataFrameLoader, SilverTransformer, SparkSessionFactory

    di = data_interval_start.strftime("%Y%m%d")
    data_final = data_interval_end.strftime("%Y%m%d")

    with PNCPRepository() as repo:
        registros = repo.buscar_raw_por_periodo(di, data_final)

    if not registros:
        print("Nenhum registro na Bronze para o período.")
        return

    spark = SparkSessionFactory.get_or_create()
    loader = DataFrameLoader(spark)
    transformer = SilverTransformer()

    df_raw = loader.from_records(registros)
    df_silver = transformer.transform(df_raw)
    processados = transformer.to_pydantic_list(df_silver)

    with PNCPRepository() as repo:
        resultado = repo.inserir_processados(processados)
        total = repo.contar("contratacoes_processadas")

    print(
        f"Silver → inseridos: {resultado.inseridos} | "
        f"atualizados: {resultado.atualizados} | "
        f"total na coleção: {total}"
    )


def build_gold(data_interval_start, data_interval_end, **kwargs) -> None:
    """Task Gold: lê da Silver, agrega e persiste nas coleções Gold."""
    from src.loading import PNCPRepository
    from src.processing import DataFrameLoader, GoldBuilder, SparkSessionFactory

    di = data_interval_start.strftime("%Y%m%d")
    data_final = data_interval_end.strftime("%Y%m%d")

    with PNCPRepository() as repo:
        registros = repo.buscar_processados_por_periodo(di, data_final)

    if not registros:
        print("Nenhum registro na Silver para o período.")
        return

    spark = SparkSessionFactory.get_or_create()
    loader = DataFrameLoader(spark)
    builder = GoldBuilder()

    df_silver = loader.from_records(registros)
    resultado_gold = builder.build_all(df_silver, periodo_inicio=di, periodo_fim=data_final)

    with PNCPRepository() as repo:
        resumo = repo.salvar_gold(resultado_gold)

    for colecao, res in resumo.items():
        print(
            f"{colecao} → inseridos: {res.inseridos} | "
            f"atualizados: {res.atualizados} | "
            f"erros: {res.erros}"
        )


# ---------------------------------------------------------------------------
# Definição do DAG
# ---------------------------------------------------------------------------

with DAG(
    dag_id="pncp_pipeline",
    description="Coleta e processa contratações do PNCP: Bronze → Silver → Gold",
    schedule="@daily",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    default_args={
        "owner": "pncp",
        "retries": 2,
        "retry_delay": timedelta(minutes=5),
    },
    tags=["pncp"],
) as dag:

    t_ingest = PythonOperator(
        task_id="ingest_bronze",
        python_callable=ingest_bronze,
    )

    t_transform = PythonOperator(
        task_id="transform_silver",
        python_callable=transform_silver,
    )

    t_gold = PythonOperator(
        task_id="build_gold",
        python_callable=build_gold,
    )

    t_ingest >> t_transform >> t_gold
