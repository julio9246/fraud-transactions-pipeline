"""
Etapa de Data Quality automatizado.

Requisito do case: monitorar através de indicadores/métricas (quantidade de
registros, quantidade de erros, % de conformidade) e reportar problemas e
anomalias (valores faltantes, inconsistentes, incorretos).

Decisão técnica: uso o Great Expectations (`gx.from_pandas`) como motor de
validação porque é o framework open-source mais usado do mercado para esse
tipo de checagem declarativa, e porque ele já devolve, por expectativa,
`unexpected_count` / `unexpected_index_list` -- exatamente o que precisamos
para calcular "quantidade de erros" e "% de conformidade" por regra.

Nota de implementação: o GX aqui valida um `toPandas()` do dado (via
`gx.from_pandas`), não o DataFrame Spark diretamente. Isso é intencional
para manter a API simples e estável entre
versões do GX (a integração "nativa" GX+Spark tem uma superfície de API
mais instável entre versões 0.x/1.x). Para um volume de dados que não
caiba confortavelmente em um único driver, a alternativa correta seria (a)
rodar as expectations em uma amostra representativa, ou (b) usar a
integração GX Spark Datasource nativa em vez de `toPandas()`.

Além do relatório por expectativa, calculamos uma métrica agregada de
"registros com pelo menos um erro" (união dos índices que falharam em
qualquer checagem), que é o número usado para "% de conformidade".
"""

import json
import sys
from datetime import datetime, timezone
from pathlib import Path

import great_expectations as gx
import pandas as pd

from pipeline.schema import (
    ADDRESS_REGEX,
    KNOWN_AGE_GROUPS,
    KNOWN_ANOMALY_LABELS,
    KNOWN_LOCATION_REGIONS,
    KNOWN_TRANSACTION_TYPES,
    RAW_COLUMNS,
    RISK_SCORE_MAX,
    RISK_SCORE_MIN,
)


def _build_expectation_checks(gdf) -> list:
    """Define todas as expectations e devolve a lista de resultados (COMPLETE,
    com índices das linhas que falharam) já anotados com uma descrição
    legível para o relatório final."""

    checks = []

    def run(fn, *, description, **kwargs):
        result = fn(result_format="COMPLETE", **kwargs)
        checks.append({"description": description, "kwargs": kwargs, "result": result})

    run(
        gdf.expect_table_columns_to_match_set,
        description="Schema: colunas esperadas presentes",
        column_set=RAW_COLUMNS,
        exact_match=False,
    )

    for col in ["timestamp", "sending_address", "receiving_address", "amount", "transaction_type", "risk_score"]:
        run(
            gdf.expect_column_values_to_not_be_null,
            description=f"Valores faltantes em '{col}'",
            column=col,
        )

    for col in ["sending_address", "receiving_address"]:
        run(
            gdf.expect_column_values_to_match_regex,
            description=f"Formato de endereço inválido em '{col}'",
            column=col,
            regex=ADDRESS_REGEX,
        )

    run(
        gdf.expect_column_values_to_be_between,
        description="'amount' negativo (valor incorreto)",
        column="amount",
        min_value=0,
        max_value=None,
    )
    run(
        gdf.expect_column_values_to_be_between,
        description="'risk_score' fora da faixa 0-100 (valor incorreto)",
        column="risk_score",
        min_value=RISK_SCORE_MIN,
        max_value=RISK_SCORE_MAX,
    )
    run(
        gdf.expect_column_values_to_be_in_set,
        description="'transaction_type' fora do domínio conhecido (valor inconsistente)",
        column="transaction_type",
        value_set=sorted(KNOWN_TRANSACTION_TYPES),
    )
    run(
        gdf.expect_column_values_to_be_in_set,
        description="'location_region' fora do domínio conhecido (valor incorreto)",
        column="location_region",
        value_set=sorted(KNOWN_LOCATION_REGIONS),
    )
    run(
        gdf.expect_column_values_to_be_in_set,
        description="'age_group' fora do domínio conhecido (valor inconsistente)",
        column="age_group",
        value_set=sorted(KNOWN_AGE_GROUPS),
    )
    run(
        gdf.expect_column_values_to_be_in_set,
        description="'anomaly' fora do domínio conhecido (valor inconsistente)",
        column="anomaly",
        value_set=sorted(KNOWN_ANOMALY_LABELS),
    )

    return checks


NUMERIC_COLUMNS = ["timestamp", "amount", "risk_score", "login_frequency", "session_duration"]


def run_data_quality(input_csv_path: str, report_dir: str, stage: str = "raw") -> dict:
    # Lemos tudo como string de propósito: essa é a checagem sobre o dado
    # "cru" (antes da camada de limpeza), então queremos ver o dado
    # exatamente como chegou, inclusive lixo não-numérico.
    df = pd.read_csv(input_csv_path, dtype=str)
    total_records = len(df)

    # Para as expectations que comparam faixas numéricas (amount, risk_score,
    # etc.) precisamos de um dtype numérico. Valores que não convertem viram
    # NaN e são pegos pelas checagens de "not_null" correspondentes -- ou
    # seja, lixo não-numérico é reportado como valor faltante/inválido, não
    # descartado silenciosamente nem quebra a checagem.
    df_numeric = df.copy()
    for col in NUMERIC_COLUMNS:
        if col in df_numeric.columns:
            df_numeric[col] = pd.to_numeric(df_numeric[col], errors="coerce")

    gdf = gx.from_pandas(df_numeric)
    checks = _build_expectation_checks(gdf)

    failing_indexes = set()
    expectations_report = []
    for check in checks:
        result = check["result"]
        unexpected_index_list = result["result"].get("unexpected_index_list") or []
        unexpected_count = result["result"].get("unexpected_count", 0)
        element_count = result["result"].get("element_count", total_records)
        failing_indexes.update(unexpected_index_list)

        expectations_report.append(
            {
                "description": check["description"],
                "column": check["kwargs"].get("column"),
                "success": bool(result["success"]),
                "unexpected_count": int(unexpected_count or 0),
                "element_count": int(element_count or 0),
                "unexpected_percent": round((unexpected_count or 0) / total_records * 100, 2) if total_records else 0.0,
                "example_unexpected_values": (result["result"].get("partial_unexpected_list") or [])[:5],
            }
        )

    n_duplicated_rows = int(df.duplicated().sum())
    missing_by_column = {col: int(df[col].isna().sum() + (df[col] == "").sum()) for col in df.columns}

    records_with_errors = len(failing_indexes)
    records_ok = total_records - records_with_errors
    conformity_pct = round(records_ok / total_records * 100, 2) if total_records else 0.0
    error_rate_pct = round(records_with_errors / total_records * 100, 2) if total_records else 0.0

    report = {
        "stage": stage,
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "source_file": str(input_csv_path),
        "total_records": total_records,
        "records_with_errors": records_with_errors,
        "records_ok": records_ok,
        "conformity_pct": conformity_pct,
        "error_rate_pct": error_rate_pct,
        "duplicated_rows": n_duplicated_rows,
        "missing_values_by_column": missing_by_column,
        "expectations": expectations_report,
    }

    report_path = Path(report_dir)
    report_path.mkdir(parents=True, exist_ok=True)

    json_path = report_path / f"data_quality_{stage}.json"
    with open(json_path, "w") as f:
        json.dump(report, f, indent=2, ensure_ascii=False)

    md_path = report_path / f"data_quality_{stage}.md"
    with open(md_path, "w") as f:
        f.write(_render_markdown(report))

    print(
        f"[data_quality:{stage}] total={total_records} erros={records_with_errors} "
        f"conformidade={conformity_pct}% duplicadas={n_duplicated_rows}"
    )
    print(f"[data_quality:{stage}] relatório salvo em {json_path} e {md_path}")

    return report


def _render_markdown(report: dict) -> str:
    lines = [
        f"# Relatório de Qualidade de Dados — etapa `{report['stage']}`",
        "",
        f"- Gerado em: {report['generated_at']}",
        f"- Arquivo fonte: `{report['source_file']}`",
        f"- Total de registros: **{report['total_records']}**",
        f"- Registros com ao menos 1 erro: **{report['records_with_errors']}**",
        f"- Registros conformes: **{report['records_ok']}**",
        f"- **% de conformidade: {report['conformity_pct']}%**",
        f"- % de erro: {report['error_rate_pct']}%",
        f"- Linhas duplicadas: {report['duplicated_rows']}",
        "",
        "## Valores faltantes por coluna",
        "",
        "| coluna | qtd. faltantes |",
        "|---|---|",
    ]
    for col, n in report["missing_values_by_column"].items():
        lines.append(f"| {col} | {n} |")

    lines += ["", "## Checagens de qualidade (Great Expectations)", "", "| checagem | sucesso | qtd. erros | % erros | exemplos |", "|---|---|---|---|---|"]
    for exp in report["expectations"]:
        status = "OK" if exp["success"] else "FALHOU"
        examples = ", ".join(str(v) for v in exp["example_unexpected_values"])
        lines.append(f"| {exp['description']} | {status} | {exp['unexpected_count']} | {exp['unexpected_percent']}% | {examples} |")

    return "\n".join(lines) + "\n"


if __name__ == "__main__":
    input_csv = sys.argv[1]
    report_dir = sys.argv[2]
    stage = sys.argv[3] if len(sys.argv) > 3 else "raw"
    run_data_quality(input_csv, report_dir, stage)
