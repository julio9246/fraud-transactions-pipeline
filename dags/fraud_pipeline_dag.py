"""
DAG de orquestração da pipeline de transações.

Decisão de orquestração: Apache Airflow, usando a TaskFlow API (`@dag`/
`@task`), que é a forma moderna e mais legível de escrever DAGs no Airflow
2.x — cada `@task` vira uma tarefa com dependências inferidas
automaticamente pela forma como as funções são chamadas (em vez de
declarar `>>` manualmente para tudo).

Cada task chama diretamente as funções Python de `src/pipeline`. Como o
Spark roda em modo local (`local[*]`, sem cluster externo), não precisamos
de um `SparkSubmitOperator`/cluster remoto — o worker do Airflow já é o
driver Spark. Isso simplifica bastante o deploy (um único container), ao
custo de não escalar horizontalmente; para o volume de dados atual essa é
uma troca razoável, e a evolução natural (Spark cluster / Databricks Jobs
/ KubernetesPodOperator) está documentada no README.

Fluxo:
  ingest_raw_data
      -> check_data_quality_raw (Great Expectations sobre o CSV bruto)
      -> clean_data (camada silver + quarentena)
          -> build_region_risk_table   \
          -> build_top3_last_sale_table >-> summarize_pipeline_run
"""

from __future__ import annotations

import logging
import os
import sys
from datetime import datetime

from airflow.decorators import dag, task

logger = logging.getLogger(__name__)

# Permite importar o pacote `pipeline` (em /opt/airflow/src dentro do
# container) sem precisar empacotar/instalar como lib.
SRC_PATH = os.environ.get("PIPELINE_SRC_PATH", "/opt/airflow/src")
if SRC_PATH not in sys.path:
    sys.path.insert(0, SRC_PATH)

DATA_ROOT = os.environ.get("PIPELINE_DATA_ROOT", "/opt/airflow/data")
REPORTS_ROOT = os.environ.get("PIPELINE_REPORTS_ROOT", "/opt/airflow/reports")
INPUT_CSV = os.environ.get("PIPELINE_INPUT_CSV", f"{DATA_ROOT}/input/df_fraud_credit.csv")

# Gate de qualidade "soft": abaixo desse percentual de conformidade, a
# pipeline continua rodando (não bloqueia a entrega das tabelas-resultado),
# mas a task falha nos logs como um alerta visível na UI do Airflow. Em um
# ambiente real isso viraria uma notificação (Slack/e-mail/PagerDuty) e,
# dependendo da criticidade, um `AirflowFailException` de verdade para
# interromper o pipeline.
MIN_CONFORMITY_PCT = float(os.environ.get("PIPELINE_MIN_CONFORMITY_PCT", "85"))


@dag(
    dag_id="fraud_transactions_pipeline",
    description="Ingestão, limpeza, geração das tabelas-resultado e monitoramento de qualidade de dados de transações",
    schedule="@daily",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=["fraud-detection"],
    default_args={
        "owner": "julio",
        "retries": 1,
    },
)
def fraud_transactions_pipeline():
    @task()
    def ingest_raw_data() -> str:
        from pipeline.ingest import ingest

        bronze_path = f"{DATA_ROOT}/bronze/transactions"
        n = ingest(INPUT_CSV, bronze_path)
        logger.info("Ingeridos %s registros para %s", n, bronze_path)
        return bronze_path

    @task()
    def check_data_quality_raw() -> dict:
        from pipeline.data_quality import run_data_quality

        report = run_data_quality(INPUT_CSV, f"{REPORTS_ROOT}/data_quality", stage="raw")

        if report["conformity_pct"] < MIN_CONFORMITY_PCT:
            logger.warning(
                "ALERTA DE QUALIDADE: conformidade %.2f%% abaixo do mínimo esperado (%.2f%%). "
                "Registros com erro: %s de %s. Ver relatório em %s/data_quality_raw.md",
                report["conformity_pct"],
                MIN_CONFORMITY_PCT,
                report["records_with_errors"],
                report["total_records"],
                REPORTS_ROOT,
            )
        return report

    @task()
    def clean_data(bronze_path: str) -> dict:
        from pipeline.clean import clean

        stats = clean(
            bronze_path,
            f"{DATA_ROOT}/silver/transactions",
            f"{DATA_ROOT}/quarantine/transactions",
        )
        logger.info("Limpeza concluída: %s", stats)
        return stats

    @task()
    def build_region_risk_table(_clean_stats: dict) -> str:
        from pipeline.transform_region_risk import build_region_risk_table as _build

        output_path = f"{DATA_ROOT}/gold/region_risk_ranking"
        _build(f"{DATA_ROOT}/silver/transactions", output_path)
        return output_path

    @task()
    def build_top3_last_sale_table(_clean_stats: dict) -> str:
        from pipeline.transform_top3_sales import build_top3_last_sale_table as _build

        output_path = f"{DATA_ROOT}/gold/top3_last_sale_by_address"
        _build(f"{DATA_ROOT}/silver/transactions", output_path)
        return output_path

    @task()
    def summarize_pipeline_run(dq_report: dict, clean_stats: dict, region_path: str, top3_path: str) -> None:
        logger.info("===== Resumo da execução da pipeline =====")
        logger.info("Qualidade (raw): %s", dq_report)
        logger.info("Limpeza (silver/quarentena): %s", clean_stats)
        logger.info("Tabela 1 (region x risk_score) em: %s", region_path)
        logger.info("Tabela 2 (top 3 last sale) em: %s", top3_path)

    bronze_path = ingest_raw_data()
    dq_report = check_data_quality_raw()
    clean_stats = clean_data(bronze_path)

    region_path = build_region_risk_table(clean_stats)
    top3_path = build_top3_last_sale_table(clean_stats)

    summarize_pipeline_run(dq_report, clean_stats, region_path, top3_path)


fraud_transactions_pipeline()
