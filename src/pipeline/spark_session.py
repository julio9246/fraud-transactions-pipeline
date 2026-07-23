"""
Factory central de SparkSession usada por todos os jobs da pipeline.

Decisão técnica: PySpark em modo local (`local[*]`), sem cluster gerenciado
(Databricks/EMR/etc). Isso mantém a solução 100% executável dentro de um
único container Docker, o que atende ao requisito de "conteinerização" do
desafio. Para um volume de dados maior (produção), o mesmo código roda sem
alterações em um cluster Spark real (Databricks, EMR, Spark on Kubernetes)
bastando trocar o `.master()` — essa é a principal vantagem de usar a API do
Spark aqui em vez de, por exemplo, pandas puro.
"""

from pyspark.sql import SparkSession


def get_spark_session(app_name: str = "fraud_pipeline") -> SparkSession:
    return (
        SparkSession.builder.appName(app_name)
        .master("local[*]")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.driver.memory", "2g")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
