"""
Etapa 2 - Limpeza (camada "silver").

Regras de limpeza aplicadas:
  1. Cast de tipos (timestamp/valores numéricos), trim + lowercase em
     colunas categóricas/endereços para evitar duplicidade por
     caixa-alta/espacos (" Europe" != "europe").
  2. Remoção de duplicatas exatas.
  3. Validação linha a linha contra as regras de negócio conhecidas
     (endereço no formato correto, amount >= 0, risk_score entre 0-100,
     transaction_type dentro do domínio esperado, timestamp presente).

Decisão importante: registros que falham na validação NÃO são
descartados silenciosamente. Eles são separados em uma camada de
"quarentena" (`data/quarantine`), com o motivo poderia ser adicionado por
regra caso a caso. Isso é o que permite ao módulo de qualidade de dados
reportar quantidade de erros e % de conformidade de forma auditável, e
permite ao time de negócio inspecionar depois o que foi rejeitado, em vez
de simplesmente sumir.
"""

import sys

from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, LongType

from pipeline.schema import (
    ADDRESS_REGEX,
    KNOWN_LOCATION_REGIONS,
    KNOWN_TRANSACTION_TYPES,
    RISK_SCORE_MAX,
    RISK_SCORE_MIN,
)
from pipeline.spark_session import get_spark_session


def clean(bronze_path: str, silver_path: str, quarantine_path: str):
    spark = get_spark_session("clean")
    raw = spark.read.parquet(bronze_path)

    df = raw.select(
        F.col("timestamp").cast(LongType()).alias("timestamp"),
        F.trim(F.lower(F.col("sending_address"))).alias("sending_address"),
        F.trim(F.lower(F.col("receiving_address"))).alias("receiving_address"),
        F.col("amount").cast(DoubleType()).alias("amount"),
        F.trim(F.lower(F.col("transaction_type"))).alias("transaction_type"),
        F.trim(F.col("location_region")).alias("location_region"),
        F.trim(F.col("ip_prefix")).alias("ip_prefix"),
        F.col("login_frequency").cast(LongType()).alias("login_frequency"),
        F.col("session_duration").cast(LongType()).alias("session_duration"),
        F.trim(F.col("purchase_pattern")).alias("purchase_pattern"),
        F.trim(F.col("age_group")).alias("age_group"),
        F.col("risk_score").cast(DoubleType()).alias("risk_score"),
        F.trim(F.col("anomaly")).alias("anomaly"),
    ).dropDuplicates()

    is_valid = (
        F.col("timestamp").isNotNull()
        & (F.col("timestamp") > 0)
        & F.col("sending_address").rlike(ADDRESS_REGEX)
        & F.col("receiving_address").rlike(ADDRESS_REGEX)
        & F.col("amount").isNotNull()
        & (F.col("amount") >= 0)
        & F.col("transaction_type").isin(list(KNOWN_TRANSACTION_TYPES))
        & F.col("location_region").isin(list(KNOWN_LOCATION_REGIONS))
        & F.col("risk_score").isNotNull()
        & F.col("risk_score").between(RISK_SCORE_MIN, RISK_SCORE_MAX)
    )

    df = df.withColumn("_is_valid", is_valid)

    good = df.filter(F.col("_is_valid")).drop("_is_valid")
    bad = df.filter(~F.col("_is_valid")).drop("_is_valid")

    good.write.mode("overwrite").parquet(silver_path)
    bad.write.mode("overwrite").parquet(quarantine_path)

    total = df.count()
    n_good = good.count()
    n_bad = bad.count()
    print(f"[clean] total={total} validos={n_good} quarentena={n_bad}")
    return {"total": total, "valid": n_good, "quarantined": n_bad}


if __name__ == "__main__":
    clean(sys.argv[1], sys.argv[2], sys.argv[3])
