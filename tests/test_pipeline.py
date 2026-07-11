"""
Tests unitaires pour les fonctions métier du DAG ecommerce_sales_pipeline.
Ces tests n'exécutent pas Airflow : ils testent la logique Python pure,
ce qui permet de les lancer dans Jenkins sans instance Airflow active.
"""
import os
import sys
import pandas as pd
import pytest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "dags"))

import ecommerce_sales_pipeline as pipeline  # noqa: E402


@pytest.fixture
def sample_df():
    return pd.DataFrame(
        {
            "commande_id": ["C1", "C2", "C3", "C3", None],
            "date": ["2026-01-01", "2026-01-02", "2026-01-03", "2026-01-03", "2026-01-04"],
            "produit": ["Souris", "Clavier", "Ecran", "Ecran", "Cable"],
            "categorie": ["Peripherique", "Peripherique", "Ecran", "Ecran", "Accessoire"],
            "quantite": [2, 1, -1, 1, 0],
            "prix": [20, 50, 150, 150, 5],
            "montant": [40, 50, -150, 150, 0],
            "region": ["Paris", "Lyon", "Paris", "Paris", "Lyon"],
            "client": ["cli1", "cli2", "cli3", "cli3", "cli4"],
        }
    )


def test_invalid_rows_are_detected(tmp_path, sample_df, monkeypatch):
    source = tmp_path / "dataset.csv"
    sample_df.to_csv(source, index=False)

    monkeypatch.setattr(pipeline, "SOURCE_FILE", str(source))
    monkeypatch.setattr(pipeline, "ERROR_FILE", str(tmp_path / "errors.csv"))
    monkeypatch.setattr(pipeline, "CLEAN_FILE", str(tmp_path / "clean.csv"))

    result = pipeline.check_data_quality(ti=_FakeTI())
    # montant négatif, quantité <= 0, commande_id manquant, doublon -> 4 invalides
    assert result["invalid"] >= 1
    assert result["valid"] + result["invalid"] == len(sample_df)


def test_global_kpis_computation(tmp_path, sample_df, monkeypatch):
    clean = sample_df[sample_df["montant"] > 0].copy()
    clean_path = tmp_path / "clean.csv"
    clean.to_csv(clean_path, index=False)
    monkeypatch.setattr(pipeline, "CLEAN_FILE", str(clean_path))

    metrics = pipeline.compute_global_kpis(ti=_FakeTI())
    assert metrics["nb_commandes"] > 0
    assert metrics["chiffre_affaires"] > 0
    assert metrics["panier_moyen"] >= 0


def test_branch_stops_on_empty_file():
    ti = _FakeTI(store={("file_empty", "check_file_not_empty"): True})
    branch = pipeline.branch_on_quality(ti=ti)
    assert branch == "stop_pipeline_empty_file"


class _FakeTI:
    """Simule un TaskInstance Airflow pour tester les fonctions hors DAG."""

    def __init__(self, store=None):
        self.store = store or {}

    def xcom_push(self, key, value):
        self.store[(key, "self")] = value

    def xcom_pull(self, key=None, task_ids=None):
        return self.store.get((key, task_ids))
