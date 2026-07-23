# Imagem única contendo Airflow (orquestração) + PySpark local (processamento)
# + Great Expectations (qualidade de dados). Escolha deliberada de manter
# tudo em um único container para atender ao requisito de "conteinerização
# simples, executável em qualquer ambiente" do desafio -- sem depender de
# um cluster Spark externo ou de múltiplos serviços do Airflow
# (webserver/scheduler/worker separados), que fariam sentido em produção
# mas adicionariam complexidade desnecessária para este exercício.
FROM apache/airflow:2.9.3-python3.11

USER root

# PySpark precisa de uma JVM. openjdk-17-jre-headless é o suficiente para
# rodar o Spark em modo local (não precisamos do JDK completo).
RUN apt-get update \
    && apt-get install -y --no-install-recommends openjdk-17-jre-headless procps \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/*

ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
ENV PATH="${JAVA_HOME}/bin:${PATH}"

USER airflow

COPY requirements.txt /requirements.txt
RUN pip install --no-cache-dir -r /requirements.txt

# Código da pipeline e da DAG. Em desenvolvimento, o docker-compose.yml
# sobrepõe esses caminhos com bind mounts (pra editar sem rebuildar a
# imagem); em produção, o ideal é remover os mounts e confiar apenas no
# que foi copiado aqui, versionado junto com a imagem.
COPY src/ /opt/airflow/src/
COPY dags/ /opt/airflow/dags/

ENV PIPELINE_SRC_PATH=/opt/airflow/src
ENV PIPELINE_DATA_ROOT=/opt/airflow/data
ENV PIPELINE_REPORTS_ROOT=/opt/airflow/reports
ENV PIPELINE_INPUT_CSV=/opt/airflow/data/input/df_fraud_credit.csv
ENV PIPELINE_MIN_CONFORMITY_PCT=85
ENV AIRFLOW__CORE__LOAD_EXAMPLES=False
