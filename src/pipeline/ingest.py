"""
Etapa 1 - Ingestão (camada "bronze").

Lê o CSV bruto e grava em Parquet sem qualquer transformação de tipo/valor,
apenas adicionando metadados técnicos de auditoria (`_ingested_at`,
`_source_file`). Isso segue o princípio de arquitetura em camadas
(bronze/silver/gold): a camada bronze é uma cópia fiel da fonte, então se
uma regra de limpeza mudar no futuro, dá pra reprocessar a partir daqui sem
precisar reler o CSV original.
"""

import sys
from datetime import datetime, timezone

from pyspark.sql import functions as F

from pipeline.schema import RAW_COLUMNS
from pipeline.spark_session import get_spark_session


def ingest(input_path: str, bronze_path: str) -> int:
    spark = get_spark_session("ingest")

    df = (
        spark.read.option("header", True)
        .option("inferSchema", False)  # tudo como string aqui; cast é responsabilidade da camada de limpeza
        .csv(input_path)
    )

    missing_cols = set(RAW_COLUMNS) - set(df.columns)
    if missing_cols:
        raise ValueError(
            f"CSV de entrada não contém as colunas esperadas: {sorted(missing_cols)}"
        )

    df = df.withColumn("_ingested_at", F.lit(datetime.now(timezone.utc).isoformat()))
    df = df.withColumn("_source_file", F.lit(input_path))

    df.write.mode("overwrite").parquet(bronze_path)

    record_count = df.count()
    print(f"[ingest] {record_count} registros lidos de '{input_path}' -> '{bronze_path}'")
    return record_count


if __name__ == "__main__":
    ingest(sys.argv[1], sys.argv[2])
