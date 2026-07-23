"""
Definições de schema e domínios de valores esperados para o dataset de
transações. Centralizar isso aqui evita "magic strings" espalhadas pelos
jobs e é a mesma fonte usada tanto na limpeza quanto na checagem de
qualidade de dados (evita os dois ficarem dessincronizados).
"""

RAW_COLUMNS = [
    "timestamp",
    "sending_address",
    "receiving_address",
    "amount",
    "transaction_type",
    "location_region",
    "ip_prefix",
    "login_frequency",
    "session_duration",
    "purchase_pattern",
    "age_group",
    "risk_score",
    "anomaly",
]

# Domínios "conhecidos". São tratados como listas de referência para a
# checagem de qualidade (valores fora do domínio são reportados como
# "inconsistentes") e, para transaction_type e location_region, também
# usados como gate de quarentena na limpeza (ver clean.py) -- essas duas
# colunas alimentam diretamente as tabelas-resultado, então um valor fora
# do domínio nelas não pode vazar pro resultado final.
#
# Atualizado a partir do dataset REAL completo (não da amostra pequena
# inicial de 6 linhas): rodando a pipeline com o arquivo completo,
# descobrimos que "scam" e "phishing" são tipos de transação legítimos
# (faz sentido, é um dataset de detecção de fraude) que não apareciam na
# amostra original.
KNOWN_TRANSACTION_TYPES = {"transfer", "purchase", "sale", "scam", "phishing"}
KNOWN_AGE_GROUPS = {"new", "established", "veteran"}
KNOWN_ANOMALY_LABELS = {"low_risk", "moderate_risk", "high_risk"}

# Também descoberto rodando com o dataset completo: existem ~5.8 mil linhas
# com location_region = "0" -- claramente um valor incorreto/corrompido,
# não uma região de verdade. Sem esse domínio, essas linhas apareceriam
# como uma região fantasma "0" na Tabela-resultado 1 (region x risk_score).
KNOWN_LOCATION_REGIONS = {"North America", "Europe", "Asia", "South America", "Africa"}

# Endereços no formato de wallet EVM: "0x" + 40 caracteres hexadecimais.
ADDRESS_REGEX = r"^0x[a-fA-F0-9]{40}$"

# Faixa plausível de risk_score observada nos dados (0 a 100).
RISK_SCORE_MIN = 0.0
RISK_SCORE_MAX = 100.0
