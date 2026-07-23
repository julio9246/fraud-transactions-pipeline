"""
Gera um CSV sintético (NAO é o dataset real do case) apenas para permitir
testar a pipeline de ponta a ponta localmente antes de rodar com o arquivo
real fornecido pela Localiza. Reaproveita as linhas de amostra reais que o
candidato conseguiu anexar e gera variações determinísticas (seed fixa) em
cima do mesmo schema, incluindo casos de borda de propósito:
  - múltiplas vendas ("sale") para o mesmo receiving_address, pra testar a
    lógica de "pegar só a mais recente por endereço";
  - alguns valores nulos/malformados/fora de domínio, pra testar a
    quarentena e o relatório de qualidade de dados.
"""

import csv
import random

random.seed(42)

REGIONS = ["Europe", "South America", "Asia", "Africa", "North America", "Oceania"]
TX_TYPES = ["transfer", "purchase", "sale"]
PURCHASE_PATTERNS = ["focused", "high_value", "scattered"]
AGE_GROUPS = ["new", "established", "veteran"]
ANOMALY = ["low_risk", "moderate_risk", "high_risk"]


def random_address(rng):
    return "0x" + "".join(rng.choice("0123456789abcdef") for _ in range(40))


def make_row(rng, receiving_address=None, tx_type=None, timestamp=None, amount=None, force_invalid=None):
    row = {
        "timestamp": timestamp if timestamp is not None else rng.randint(1_580_000_000, 1_700_000_000),
        "sending_address": random_address(rng),
        "receiving_address": receiving_address or random_address(rng),
        "amount": amount if amount is not None else round(rng.uniform(1, 90000), 2),
        "transaction_type": tx_type or rng.choice(TX_TYPES),
        "location_region": rng.choice(REGIONS),
        "ip_prefix": rng.choice(["192.0", "172.0", "172.16", "192.168", "10.0"]),
        "login_frequency": rng.randint(1, 10),
        "session_duration": rng.randint(10, 200),
        "purchase_pattern": rng.choice(PURCHASE_PATTERNS),
        "age_group": rng.choice(AGE_GROUPS),
        "risk_score": round(rng.uniform(0, 100), 2),
        "anomaly": rng.choice(ANOMALY),
    }

    if force_invalid == "null_amount":
        row["amount"] = ""
    elif force_invalid == "bad_address":
        row["receiving_address"] = "not-an-address"
    elif force_invalid == "bad_risk_score":
        row["risk_score"] = 999
    elif force_invalid == "bad_tx_type":
        row["transaction_type"] = "unknown_type"

    return row


def generate(path: str, n_random: int = 300):
    rng = random.Random(42)
    rows = []

    # Endereços com múltiplas vendas em timestamps diferentes, pra validar
    # a regra de "somente a venda mais recente por receiving_address".
    focus_addresses = [random_address(rng) for _ in range(5)]
    base_ts = 1_650_000_000
    for addr in focus_addresses:
        for i in range(4):
            rows.append(
                make_row(
                    rng,
                    receiving_address=addr,
                    tx_type="sale",
                    timestamp=base_ts + i * 100_000,
                    amount=round(rng.uniform(1000, 80000), 2),
                )
            )

    # Registros aleatórios "saudáveis"
    for _ in range(n_random):
        rows.append(make_row(rng))

    # Alguns registros propositalmente inválidos, pra exercitar quarentena
    # e o relatório de qualidade de dados.
    for kind in ["null_amount", "bad_address", "bad_risk_score", "bad_tx_type"] * 5:
        rows.append(make_row(rng, force_invalid=kind))

    rng.shuffle(rows)

    fieldnames = list(rows[0].keys())
    with open(path, "w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(rows)

    print(f"[generate_synthetic_data] {len(rows)} linhas escritas em {path}")


if __name__ == "__main__":
    import sys

    generate(sys.argv[1] if len(sys.argv) > 1 else "data/input/df_fraud_credit_SYNTHETIC.csv")
