"""
Logique métier pure du pipeline e-commerce (pandas / pymongo uniquement,
AUCUNE dépendance à Airflow). Ce découplage permet à Jenkins de tester
cette logique sans avoir besoin d'installer Apache Airflow (ce qui posait
un conflit de version avec Python 3.13 fourni par l'image Jenkins).

Le DAG (ecommerce_sales_pipeline.py) importe ces fonctions et se contente
d'orchestrer les appels + la gestion des XComs.
"""
import pandas as pd
from pymongo import MongoClient


def compute_quality(df: pd.DataFrame):
    """Sépare les lignes valides des lignes invalides selon les règles
    métier : montant négatif, quantité <= 0, commande_id manquant ou
    dupliqué."""
    df = df.copy()
    df["commande_id_dup"] = df.duplicated(subset=["commande_id"], keep="first")
    invalid_mask = (
        df["montant"].astype(float).lt(0)
        | df["quantite"].astype(float).le(0)
        | df["commande_id"].isna()
        | df["commande_id_dup"]
    )
    invalid_rows = df[invalid_mask].drop(columns=["commande_id_dup"])
    valid_rows = df[~invalid_mask].drop(columns=["commande_id_dup"])
    return valid_rows, invalid_rows


def compute_global_kpis(df: pd.DataFrame) -> dict:
    """Calcule les indicateurs globaux (CA, panier moyen, top produits,
    CA par région, évolution mensuelle) à partir des lignes valides."""
    nb_commandes = df["commande_id"].nunique()
    nb_clients = df["client"].nunique()
    chiffre_affaires = float(df["montant"].sum())
    panier_moyen = round(chiffre_affaires / nb_commandes, 2) if nb_commandes else 0

    top_products = (
        df.groupby("produit")["quantite"]
        .sum()
        .sort_values(ascending=False)
        .head(10)
    )
    top_products_list = [
        {"product": name, "sales": int(qty)} for name, qty in top_products.items()
    ]

    df = df.copy()
    df["date"] = pd.to_datetime(df["date"])
    df["month"] = df["date"].dt.to_period("M").astype(str)
    monthly_sales = df.groupby("month")["montant"].sum().to_dict()

    region_metrics = (
        df.groupby("region")
        .agg(orders=("commande_id", "nunique"), revenue=("montant", "sum"))
        .reset_index()
        .to_dict(orient="records")
    )

    return {
        "nb_commandes": int(nb_commandes),
        "nb_clients": int(nb_clients),
        "chiffre_affaires": chiffre_affaires,
        "panier_moyen": panier_moyen,
        "top_products": top_products_list,
        "region_metrics": region_metrics,
        "monthly_sales": monthly_sales,
    }


def compute_category_metrics(df: pd.DataFrame, categorie: str) -> dict:
    """Calcule le CA et le nombre de commandes pour une catégorie donnée."""
    subset = df[df["categorie"] == categorie]
    revenue = float(subset["montant"].sum())
    orders = int(subset["commande_id"].nunique())
    return {"categorie": categorie, "revenue": revenue, "orders": orders}


def insert_report(mongo_uri: str, db_name: str, collection_name: str, report: dict):
    """Insère le rapport final dans MongoDB."""
    client = MongoClient(mongo_uri)
    try:
        client[db_name][collection_name].insert_one(report)
    finally:
        client.close()
    return "inserted"