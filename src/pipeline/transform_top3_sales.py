"""
Tabela-resultado 2: para cada "receiving_address", considerar somente a
transação mais recente (maior "timestamp") com "transaction_type" == "sale";
dentre essas (uma por endereço), listar as 3 com maior "amount".

Implementação: window function `ROW_NUMBER()` particionada por
`receiving_address` e ordenada por `timestamp` decrescente para achar a
transação de venda mais recente de cada endereço (rn == 1), e então
ordenamos esse conjunto reduzido por `amount` e pegamos o top 3. Escolhi
window function em vez de um `groupBy().agg(max(timestamp))` + join porque
precisamos do "amount" correspondente ao timestamp mais recente, não o
"amount" máximo — um `max(timestamp)` sozinho perderia essa correspondência
linha-a-linha sem um self-join extra.
"""

import sys

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window

from pipeline.spark_session import get_spark_session


def build_top3_last_sale_table(silver_path: str, output_path: str) -> DataFrame:
    spark = get_spark_session("top3_sales")
    df = spark.read.parquet(silver_path)

    sales = df.filter(F.col("transaction_type") == "sale")

    window_latest = Window.partitionBy("receiving_address").orderBy(F.col("timestamp").desc())

    latest_sale_per_address = (
        sales.withColumn("_rn", F.row_number().over(window_latest))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
    )

    result = (
        latest_sale_per_address.select(
            "receiving_address",
            "amount",
            "timestamp",
            F.from_unixtime("timestamp").alias("timestamp_readable"),
        )
        .orderBy(F.desc("amount"))
        .limit(3)
    )

    result.coalesce(1).write.mode("overwrite").option("header", True).csv(output_path)
    result.show(truncate=False)
    return result


if __name__ == "__main__":
    build_top3_last_sale_table(sys.argv[1], sys.argv[2])
