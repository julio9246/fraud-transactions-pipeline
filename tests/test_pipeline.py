"""
Testes da lógica de negócio da pipeline, usando a amostra REAL fornecida
pelo case (sample_original.csv) e uma versão estendida com casos de borda
criados propositalmente (sample_extended.csv) para exercitar:
  - quarentena de registros inválidos (timestamp/amount faltando, endereço
    mal formatado, risk_score fora da faixa);
  - a regra "somente a venda mais recente por receiving_address" —
    especialmente o caso em que a venda mais recente NÃO é a de maior
    amount, para garantir que não confundimos "mais recente" com "maior".
"""

import pandas as pd

from pipeline.clean import clean
from pipeline.ingest import ingest
from pipeline.transform_region_risk import build_region_risk_table
from pipeline.transform_top3_sales import build_top3_last_sale_table


def _run_ingest_and_clean(csv_path, layers):
    ingest(csv_path, layers["bronze"])
    return clean(layers["bronze"], layers["silver"], layers["quarantine"])


def test_ingest_preserves_row_count(spark, sample_original_csv, tmp_layers):
    n = ingest(sample_original_csv, tmp_layers["bronze"])
    assert n == 6  # 6 linhas de dado na amostra original (sem contar header)


def test_clean_quarantines_exactly_the_invalid_rows(spark, sample_extended_csv, tmp_layers):
    stats = _run_ingest_and_clean(sample_extended_csv, tmp_layers)

    # sample_extended.csv tem 4 linhas propositalmente inválidas:
    #   - timestamp faltando (receiving 0x4444...)
    #   - sending_address mal formatado ("not-an-address")
    #   - amount faltando (receiving 0x6666...)
    #   - risk_score fora da faixa 0-100 (999)
    assert stats["quarantined"] == 4
    assert stats["valid"] == stats["total"] - 4


def test_top3_picks_most_recent_sale_not_highest_amount(spark, sample_extended_csv, tmp_layers):
    _run_ingest_and_clean(sample_extended_csv, tmp_layers)
    result_df = build_top3_last_sale_table(tmp_layers["silver"], tmp_layers["gold_top3"])
    result = [row.asDict() for row in result_df.collect()]

    # 0x2222... tem duas vendas: ts=1550000000/amount=50000 e
    # ts=1660000000/amount=100. A mais recente (1660000000) tem amount=100,
    # não 50000 -- se a pipeline confundisse "mais recente" com "maior
    # amount" ela reportaria 50000 aqui, o que é o bug mais fácil de
    # cometer nesse tipo de requisito.
    row_0x2222 = next(r for r in result if r["receiving_address"] == "0x2222222222222222222222222222222222222222")
    assert row_0x2222["amount"] == 100.0
    assert row_0x2222["timestamp"] == 1660000000

    # 0x6fdc... também tem 2 vendas (a original do case + uma nova mais
    # recente e maior); a mais recente/maior (90000 @ 1650000000) deve
    # aparecer, e ela é grande o suficiente pra entrar no top 3.
    addresses_in_top3 = {r["receiving_address"] for r in result}
    assert "0x6fdc047c2391615b3facd79b4588c7e9106e49f2" in addresses_in_top3

    amounts = [r["amount"] for r in result]
    assert amounts == sorted(amounts, reverse=True)
    assert len(result) == 3


def test_top3_excludes_quarantined_and_non_sale_rows(spark, sample_extended_csv, tmp_layers):
    _run_ingest_and_clean(sample_extended_csv, tmp_layers)
    result_df = build_top3_last_sale_table(tmp_layers["silver"], tmp_layers["gold_top3"])
    result = [row.asDict() for row in result_df.collect()]

    invalid_addresses = {
        "0x4444444444444444444444444444444444444444",  # timestamp faltando
        "0x6666666666666666666666666666666666666666",  # amount faltando
        "0x7777777777777777777777777777777777777777",  # risk_score inválido
    }
    result_addresses = {r["receiving_address"] for r in result}
    assert invalid_addresses.isdisjoint(result_addresses)

    # transaction_type != "sale" nunca deveria aparecer nessa tabela
    assert "0x39f82e1c09bc6d7baccc1e79e5621ff812f50572" not in result_addresses  # é "transfer"


def test_region_risk_table_matches_independent_pandas_recomputation(spark, sample_extended_csv, tmp_layers):
    _run_ingest_and_clean(sample_extended_csv, tmp_layers)

    spark_result_df = build_region_risk_table(tmp_layers["silver"], tmp_layers["gold_region"])
    spark_result = [row.asDict() for row in spark_result_df.collect()]

    # Recomputa de forma totalmente independente (pandas, sem reusar nenhum
    # código da pipeline) a partir dos dados já limpos (camada silver), pra
    # garantir que o resultado do Spark bate com uma segunda implementação.
    silver_pd = spark.read.parquet(tmp_layers["silver"]).toPandas()
    expected = (
        silver_pd.groupby("location_region")["risk_score"]
        .mean()
        .round(2)
        .sort_values(ascending=False)
    )

    assert [r["location_region"] for r in spark_result] == list(expected.index)
    for r in spark_result:
        assert r["avg_risk_score"] == expected[r["location_region"]]

    # ordem estritamente decrescente
    avg_scores = [r["avg_risk_score"] for r in spark_result]
    assert avg_scores == sorted(avg_scores, reverse=True)
