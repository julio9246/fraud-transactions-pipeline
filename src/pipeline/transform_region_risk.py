"""
Tabela-resultado 1: "location_region" ordenado de forma decrescente pela
média de "risk_score".

Implementado como um simples groupBy + avg + orderBy — deliberadamente a
transformação mais simples do desafio, não há necessidade de janelas ou
lógica extra aqui.
"""

import sys

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from pipeline.spark_session import get_spark_session


def build_region_risk_table(silver_path: str, output_path: str) -> DataFrame:
    spark = get_spark_session("region_risk")
    df = spark.read.parquet(silver_path)

    result = (
        df.groupBy("location_region")
        .agg(
            F.round(F.avg("risk_score"), 2).alias("avg_risk_score"),
            F.count("*").alias("n_transactions"),
        )
        .orderBy(F.desc("avg_risk_score"))
    )

    result.coalesce(1).write.mode("overwrite").option("header", True).csv(output_path)
    result.show(truncate=False)
    return result


if __name__ == "__main__":
    build_region_risk_table(sys.argv[1], sys.argv[2])
