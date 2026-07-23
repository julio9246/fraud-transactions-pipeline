# Desafio Técnico — Pipeline de Dados (Localiza)

Pipeline de dados que lê um CSV de transações, limpa os dados, e gera duas
tabelas-resultado, com orquestração automatizada, execução em container e
monitoramento automatizado de qualidade de dados.

Stack usada, toda open-source: **PySpark** (processamento) + **Apache
Airflow** (orquestração) + **Great Expectations** (qualidade de dados) +
**Docker** (conteinerização).

## 1. Como rodar

1. Baixe o CSV do case (link do Google Drive fornecido no enunciado) e
   salve como `data/input/df_fraud_credit.csv`.
2. **Ajuste as permissões das pastas de dados** (necessário só na primeira
   vez, antes do primeiro `docker compose up`):

   ```bash
   mkdir -p data/input data/bronze data/silver data/gold data/quarantine reports/data_quality
   chmod -R 777 data reports
   ```

   Por quê: o container do Airflow roda como um usuário interno (`airflow`,
   uid 50000) diferente do seu usuário no host. Sem esse `chmod`, o Spark
   falha ao tentar criar diretórios dentro de `data/bronze`, `data/silver`
   etc. com um erro do tipo `Mkdirs failed to create ... (exists=false)`.
   Como isso é só o ambiente local do desafio (sem dado sensível exposto
   externamente), liberar escrita geral nessas duas pastas é uma
   simplificação aceitável — não faria isso em produção.
3. `docker compose up --build`
4. Acesse `http://localhost:8080` (usuário/senha impressos no log do
   container na primeira inicialização — Airflow em modo `standalone` cria
   um admin automaticamente).
5. Na UI, ative (unpause) e dispare a DAG `fraud_transactions_pipeline`.
6. Resultados:
   - Tabelas-resultado: `data/gold/region_risk_ranking/` e
     `data/gold/top3_last_sale_by_address/` (CSV).
   - Relatório de qualidade de dados: `reports/data_quality/data_quality_raw.{json,md}`.
   - Dados que falharam validação: `data/quarantine/transactions/` (Parquet).

Também dá pra rodar a lógica de negócio sem subir o Airflow/Docker, direto
com Python + Spark local (útil pra testar rápido durante o
desenvolvimento):

```bash
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
./scripts/run_local.sh data/input/df_fraud_credit.csv
```

Um gerador de dados sintéticos (`scripts/generate_synthetic_data.py`) foi
usado durante o desenvolvimento para testar a pipeline de ponta a ponta
antes de ter o arquivo real em mãos — não é o dataset do case, só uma
massa de teste com casos de borda propositais (múltiplas vendas por
endereço, valores nulos, fora de domínio etc.) usada nos testes
automatizados (`tests/`).

## 2. Arquitetura

Arquitetura em camadas (bronze/silver/gold), um padrão comum em pipelines
batch independente da ferramenta (o mesmo raciocínio existe no Databricks
como "medallion architecture"):

```
CSV bruto
   -> [ingest]   -> bronze/  (parquet, cópia fiel do CSV + metadados de auditoria)
   -> [DQ raw]   -> reports/data_quality/data_quality_raw.{json,md}
   -> [clean]    -> silver/  (tipado, deduplicado, validado)
                 -> quarantine/ (registros que falharam validação, para inspeção)
   -> [transform]-> gold/region_risk_ranking/        (tabela-resultado 1)
                 -> gold/top3_last_sale_by_address/  (tabela-resultado 2)
```

Cada seta é uma task da DAG do Airflow (`dags/fraud_pipeline_dag.py`).

## 3. Decisões técnicas por requisito do case

### 3.1 Processamento: PySpark local (`local[*]`)

Optei por **PySpark em modo local**, sem cluster gerenciado (Databricks,
EMR, Spark on Kubernetes). A API (DataFrame, `groupBy`, `Window`) é a
mesma utilizada em ambientes gerenciados como o Databricks — a diferença é
que aqui não há um cluster gerenciado por trás, o próprio processo Python
sobe um "mini Spark" local. Isso permite:

- Reaproveitar a mesma API de transformação distribuída independente da
  plataforma, sem depender de um serviço gerenciado.
- Rodar dentro de um único container Docker (requisito de
  conteinerização) sem precisar de infraestrutura extra.
- Trocar `.master("local[*]")` por um endereço de cluster real no futuro
  sem reescrever nenhuma lógica de transformação — só a camada de
  configuração muda.

Trade-off: modo local não escala horizontalmente. Para o volume de um CSV
de desafio técnico isso é irrelevante; para produção em escala real, o
próximo passo natural seria um cluster Spark de verdade (Databricks Jobs,
EMR, ou Spark on Kubernetes) por trás do mesmo código.

### 3.2 Orquestração: Apache Airflow

Escolhi Airflow por ser a ferramenta open-source de orquestração de dados
mais usada e mais reconhecida no mercado — é equivalente conceitual a
soluções como Databricks Workflows/Jobs, só que como projeto Apache
independente de qualquer vendor.

A DAG (`dags/fraud_pipeline_dag.py`) usa a **TaskFlow API**
(`@dag`/`@task`), a forma mais moderna de escrever DAGs no Airflow 2.x —
as dependências entre tasks são inferidas pela forma como as funções
Python se chamam, em vez de declarar `>>` manualmente.

Fluxo da DAG:

```
ingest_raw_data
check_data_quality_raw            (paralelo à limpeza — lê o CSV bruto direto)
   -> clean_data
        -> build_region_risk_table   \
        -> build_top3_last_sale_table >-> summarize_pipeline_run
```

Configurado com `schedule="@daily"` como exemplo ilustrativo — na prática
a cadência deveria acompanhar a frequência real de chegada de um novo
arquivo na fonte (poderia também ser disparado por evento, ex.: chegada de
um novo arquivo em um bucket, via `FileSensor`/`S3KeySensor`, em vez de
tempo fixo).

**Execução**: um único container Airflow em modo `standalone` (webserver +
scheduler + triggerer no mesmo processo, metadado em SQLite). Suficiente
para demonstrar e rodar a pipeline; ver seção 4 sobre a diferença para um
setup de produção.

**Alternativas consideradas**: Dagster (mais moderno, orientado a
"assets", integra nativamente com checks de qualidade de dados) e Prefect
(mais leve/pythônico). Fui de Airflow porque é o nome que qualquer time de
dados reconhece de cara — mas o desenho da pipeline (tasks bem
delimitadas, cada uma idempotente, com o dado materializado em disco entre
etapas) migraria para qualquer um dos outros dois sem muita fricção.

### 3.3 Conteinerização: Docker + docker-compose

Uma única imagem (`Dockerfile`) estendendo `apache/airflow:2.9.3`, com
Java (JRE headless, necessário pro PySpark) e as libs Python
(`requirements.txt`: pyspark, great_expectations, pandas, pytest)
instaladas por cima. `docker-compose.yml` sobe esse único serviço expondo
a porta 8080, com volumes para:

- `dags/` e `src/` (bind mount — permite editar código sem rebuildar a
  imagem durante desenvolvimento/demo);
- `data/` e `reports/` (persistem no host, fora do container, então os
  resultados sobrevivem a um `docker compose down`);
- um volume nomeado para `/opt/airflow` (metadado do Airflow — logs,
  SQLite, etc.).

Isso cumpre o requisito de "execução fácil em qualquer ambiente": quem
clonar o repositório roda `docker compose up --build` e tem tudo (Airflow
+ Spark + Great Expectations) rodando, sem instalar nada além do Docker.

### 3.4 Qualidade de dados automatizada: Great Expectations + relatório customizado

O case pede explicitamente indicadores como quantidade de registros,
quantidade de erros, percentual de conformidade, além de reportar valores
faltantes/inconsistentes/incorretos. Implementação em
`src/pipeline/data_quality.py`:

- **Great Expectations** (`gx.from_pandas`) roda um conjunto de
  expectations sobre o CSV bruto: schema (colunas esperadas presentes),
  nulos em colunas-chave, formato de endereço (regex `0x` + 40 hex),
  `amount >= 0`, `risk_score` entre 0-100, `transaction_type`/`age_group`/
  `anomaly` dentro de domínios conhecidos.
- Cada expectation devolve, no `result_format="COMPLETE"`, os índices
  exatos das linhas que falharam (`unexpected_index_list`). Um relatório
  customizado agrega a **união** desses índices para chegar num número
  único de "registros com pelo menos um erro" — e a partir daí calcula
  `% de conformidade = registros_ok / total_registros`, exatamente a
  fórmula pedida no enunciado (qtd. erros / qtd. registros).
- O relatório é salvo em dois formatos: `data_quality_raw.json`
  (estruturado, para consumo por outra ferramenta/dashboard) e
  `data_quality_raw.md` (legível, com contagem de nulos por coluna e
  exemplos de valores problemáticos por checagem).
- A DAG do Airflow loga um **alerta** (`logger.warning`) quando a
  conformidade cai abaixo de um limiar configurável
  (`PIPELINE_MIN_CONFORMITY_PCT`, default 85%) — hoje é um "soft gate"
  (não interrompe a pipeline), pensado para virar uma notificação
  real (Slack/e-mail) ou um `AirflowFailException` de verdade em produção,
  dependendo de quão crítica for a anomalia.
- Registros que falham a validação vão para uma camada de **quarentena**
  (Parquet, `data/quarantine/`) em vez de serem descartados
  silenciosamente — dá pra auditar depois o que foi rejeitado e por quê.

**Por que `gx.from_pandas` e não a integração nativa GX+Spark**: a API
"clássica" do GX sobre pandas é estável e simples de usar de forma
determinística; a integração nativa com Spark mudou bastante entre versões
0.x/1.x do GX. Para o volume de um CSV isso não é um problema (o
`toPandas()` acontece uma vez, sobre um dataset pequeno); para um volume
que não caiba confortavelmente em memória do driver, o caminho certo seria
rodar as expectations sobre uma amostra representativa ou usar a
integração GX Spark Datasource diretamente.

## 4. As duas tabelas-resultado

**Tabela 1 — `location_region` por média de `risk_score` (decrescente)**
(`src/pipeline/transform_region_risk.py`): `groupBy("location_region")` +
`avg("risk_score")` + `orderBy(desc)`. A transformação mais direta do
desafio.

**Tabela 2 — top 3 `receiving_address` por `amount`, considerando somente
a venda mais recente de cada endereço** (`src/pipeline/transform_top3_sales.py`):
filtra `transaction_type == "sale"`, usa uma **window function**
(`ROW_NUMBER() OVER (PARTITION BY receiving_address ORDER BY timestamp DESC)`)
para achar a linha da venda mais recente de cada endereço (`rn == 1`), e só
então ordena esse subconjunto por `amount` e pega os 3 maiores.

Ponto de atenção nessa implementação (coberto por um teste dedicado em
`tests/test_pipeline.py`, `test_top3_picks_most_recent_sale_not_highest_amount`):
usar `max(timestamp)` sozinho num `groupBy` não funciona, porque isso não
devolve o `amount` correspondente àquele timestamp — seria necessário um
self-join extra. A window function resolve isso em uma passada só,
mantendo a linha inteira (todas as colunas) associada ao timestamp mais
recente.

## 5. Testes

`tests/test_pipeline.py` usa a amostra real fornecida no case
(`tests/sample_data/sample_original.csv`) e uma versão estendida com casos
de borda construídos propositalmente
(`tests/sample_data/sample_extended.csv`), cobrindo:

- quarentena correta de registros inválidos (timestamp/amount faltando,
  endereço malformado, `risk_score` fora da faixa);
- a regra de "venda mais recente ≠ maior amount" citada acima;
- exclusão de registros em quarentena e de tipos != "sale" da tabela 2;
- validação cruzada independente (pandas recalculando do zero, sem
  reusar nenhum código da pipeline) confirmando que a tabela 1 bate com uma
  segunda implementação.

```bash
pip install -r requirements.txt
PYTHONPATH=src pytest tests/ -v
```

Além dos testes automatizados, a DAG completa foi validada rodando de
ponta a ponta dentro do próprio Airflow (`airflow dags test
fraud_transactions_pipeline <data>`), não só como script Python solto —
ou seja, o grafo de tasks e as dependências foram exercitados de verdade,
não só a lógica de negócio isolada.

## 6. Estrutura de pastas

```
.
├── Dockerfile
├── docker-compose.yml
├── requirements.txt
├── dags/
│   └── fraud_pipeline_dag.py       # orquestração (Airflow, TaskFlow API)
├── src/pipeline/
│   ├── spark_session.py
│   ├── schema.py                   # domínios/regex/colunas esperadas
│   ├── ingest.py                   # CSV -> bronze (parquet)
│   ├── clean.py                    # bronze -> silver + quarentena
│   ├── transform_region_risk.py    # tabela-resultado 1
│   ├── transform_top3_sales.py     # tabela-resultado 2
│   └── data_quality.py             # Great Expectations + relatório customizado
├── tests/
│   ├── sample_data/                # amostra real do case + fixture estendida
│   └── test_pipeline.py
├── scripts/
│   ├── run_local.sh                # roda tudo sem Airflow/Docker
│   └── generate_synthetic_data.py  # dado sintético usado só em desenvolvimento/testes
└── data/, reports/                 # camadas bronze/silver/gold/quarantine e relatórios de DQ
```

## 7. Ajustes feitos após validar com o dataset completo

Os domínios conhecidos em `src/pipeline/schema.py` foram construídos primeiro
em cima de uma amostra pequena (6 linhas). Ao rodar a pipeline com o CSV
completo, duas coisas precisaram de ajuste:

- **`transaction_type`**: a amostra só mostrava `transfer`/`purchase`/`sale`;
  o dataset completo também tem `scam` e `phishing` (faz sentido, é um
  dataset de detecção de fraude). Sem esse ajuste, ~86 mil registros
  legítimos cairiam na quarentena por engano.
- **`location_region`**: apareceram ~5.800 linhas com o valor `"0"`, que
  claramente não é uma região válida. Isso é mais sério do que parece,
  porque `location_region` alimenta diretamente a Tabela-resultado 1 — sem
  filtrar, uma região fantasma `"0"` apareceria como linha real na tabela
  final. Adicionei `KNOWN_LOCATION_REGIONS` em `schema.py` e passei a
  validar essa coluna também no gate de quarentena (`clean.py`) e no
  relatório de qualidade (`data_quality.py`).

Isso reforça uma decisão de design da seção 3.4: como os domínios ficam
centralizados em `schema.py`, corrigir os dois casos acima foi uma edição
em um único lugar, refletida automaticamente tanto na quarentena quanto no
relatório de Great Expectations.

## 8. Produção vs. este exercício — limitações conhecidas e próximos passos

Sendo direto sobre o que eu simplificei de propósito para este desafio, e
o que mudaria num cenário real:

- **Executor do Airflow**: modo `standalone` (SQLite, execução
  sequencial) é ótimo para demonstrar e rodar localmente, mas não é para
  produção. Em produção: `CeleryExecutor` ou `KubernetesExecutor` +
  Postgres como metadb + Redis (Celery), permitindo paralelismo real entre
  DAG runs/tasks.
- **Spark local vs. cluster**: como discutido na seção 3.1, o mesmo código
  PySpark rodaria sem alteração num cluster gerenciado (Databricks Jobs,
  EMR, Spark on K8s) trocando apenas a configuração da SparkSession.
- **Quality gate soft**: hoje só loga um warning; em produção viraria uma
  notificação de verdade (Slack/e-mail/PagerDuty) e, para anomalias
  graves, um `AirflowFailException` interrompendo a pipeline antes de
  propagar dado ruim para a camada gold.
- **Particionamento**: bronze/silver/gold não estão particionados por
  data de execução — para execuções incrementais recorrentes (não apenas
  um CSV único), eu particionaria por data de ingestão e implementaria
  lógica de upsert/merge (equivalente a `MERGE INTO`/Delta Lake) em vez de
  `overwrite` a cada run.
- **Grão do dado de origem**: assumi que o CSV é uma carga única/completa
  a cada execução (`mode("overwrite")`); numa pipeline real de produção
  isso seria substituído por ingestão incremental (novo arquivo por
  execução, ou CDC).
