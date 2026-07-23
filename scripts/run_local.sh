#!/usr/bin/env bash
# Roda a pipeline inteira localmente, SEM Airflow/Docker -- útil pra testar
# rapidamente a lógica de negócio (ingest -> clean -> tabelas-resultado ->
# data quality) durante o desenvolvimento, antes de subir o container.
#
# Uso:
#   ./scripts/run_local.sh caminho/para/df_fraud_credit.csv
set -euo pipefail

INPUT_CSV="${1:?Uso: ./scripts/run_local.sh caminho/para/df_fraud_credit.csv}"
ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"

export PYTHONPATH="${ROOT_DIR}/src"

python -c "
import warnings; warnings.filterwarnings('ignore')
from pipeline.ingest import ingest
from pipeline.clean import clean
from pipeline.transform_region_risk import build_region_risk_table
from pipeline.transform_top3_sales import build_top3_last_sale_table
from pipeline.data_quality import run_data_quality

input_csv = '${INPUT_CSV}'
root = '${ROOT_DIR}'

run_data_quality(input_csv, f'{root}/reports/data_quality', stage='raw')
ingest(input_csv, f'{root}/data/bronze/transactions')
clean(f'{root}/data/bronze/transactions', f'{root}/data/silver/transactions', f'{root}/data/quarantine/transactions')
build_region_risk_table(f'{root}/data/silver/transactions', f'{root}/data/gold/region_risk_ranking')
build_top3_last_sale_table(f'{root}/data/silver/transactions', f'{root}/data/gold/top3_last_sale_by_address')
print('Pipeline concluída. Veja data/gold/ para as tabelas-resultado e reports/data_quality/ para o relatório de qualidade.')
"
