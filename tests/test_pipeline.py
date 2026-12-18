from pathlib import Path


def test_repo_entrypoints_exist():
    root = Path(__file__).resolve().parents[1]
    assert (root / "data_generator" / "generate_orders.py").is_file()
    assert (root / "jobs" / "etl_bronze_to_gold.py").is_file()
    assert (root / ".gitignore").is_file()
    assert (root / "README.md").is_file()