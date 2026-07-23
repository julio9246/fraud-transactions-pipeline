import shutil
import sys
from pathlib import Path

import pytest

TESTS_DIR = Path(__file__).parent
SRC_DIR = TESTS_DIR.parent / "src"
sys.path.insert(0, str(SRC_DIR))

from pipeline.spark_session import get_spark_session  # noqa: E402


@pytest.fixture(scope="session")
def spark():
    spark = get_spark_session("pytest")
    yield spark
    spark.stop()


@pytest.fixture()
def tmp_layers(tmp_path):
    """Diretórios temporários para bronze/silver/quarantine/gold usados em
    cada teste, isolados uns dos outros."""
    layers = {
        "bronze": tmp_path / "bronze",
        "silver": tmp_path / "silver",
        "quarantine": tmp_path / "quarantine",
        "gold_region": tmp_path / "gold_region",
        "gold_top3": tmp_path / "gold_top3",
    }
    yield {k: str(v) for k, v in layers.items()}
    shutil.rmtree(tmp_path, ignore_errors=True)


@pytest.fixture()
def sample_extended_csv():
    return str(TESTS_DIR / "sample_data" / "sample_extended.csv")


@pytest.fixture()
def sample_original_csv():
    return str(TESTS_DIR / "sample_data" / "sample_original.csv")
