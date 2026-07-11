"""
Tests unitaires pour la logique métier pure (pipeline_logic.py).
Aucune dépendance à Airflow : ces tests tournent avec juste pandas/pymongo,
ce qui évite tout conflit de version dans l'environnement Jenkins.
"""
import os
import sys

import pandas as pd
import pytest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "dags"))

from pipeline_logic import (  # noqa: E402
    compute_quality,
    compute_global_kpis,
    compute_category_metrics,
)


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


def test_invalid_rows_are_detected(sample_df):
    valid, invalid = compute_quality(sample_df)
    assert len(invalid) >= 1
    assert len(valid) + len(invalid) == len(sample_df)


def test_valid_rows_have_positive_amounts(sample_df):
    valid, _ = compute_quality(sample_df)
    assert (valid["montant"] >= 0).all()
    assert (valid["quantite"] > 0).all()


def test_global_kpis_computation(sample_df):
    valid, _ = compute_quality(sample_df)
    metrics = compute_global_kpis(valid)

    assert metrics["nb_commandes"] > 0
    assert metrics["chiffre_affaires"] > 0
    assert metrics["panier_moyen"] >= 0
    assert isinstance(metrics["top_products"], list)
    assert isinstance(metrics["region_metrics"], list)


def test_category_metrics(sample_df):
    valid, _ = compute_quality(sample_df)
    result = compute_category_metrics(valid, "Peripherique")

    assert result["categorie"] == "Peripherique"
    assert result["revenue"] >= 0
    assert result["orders"] >= 0


def test_empty_dataframe_returns_zero_kpis():
    empty_df = pd.DataFrame(
        columns=["commande_id", "date", "produit", "categorie",
                 "quantite", "prix", "montant", "region", "client"]
    )
    metrics = compute_global_kpis(empty_df)
    assert metrics["nb_commandes"] == 0
    assert metrics["chiffre_affaires"] == 0
    assert metrics["panier_moyen"] == 0
