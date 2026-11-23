"""
Ingestion de l'entité `passengers` : deux sources (EN/FR, deux schémas) unifiées en une seule
table silver, sur le modèle de `ingest_flights.py` (snapshot complet → upsert + désactivation,
option (b), watermark, garde-fou de volume).
"""
from datetime import date

import pandas as pd

from common import (
    advance_watermark,
    check_deactivation_ratio,
    check_watermark,
    fetch_csv,
    get_connection,
    read_bronze_csv,
    validate_columns,
)

ENTITY_NAME = "passengers"

PASSENGER_EN_COLS = [
    "passenger_id", "first_name", "last_name", "gender", "nationality",
    "email", "birth_date", "signup_date",
]
PASSENGER_FR_COLS = [
    "id_passager", "prenom", "nom", "genre", "nationalite",
    "email", "date_naissance", "date_inscription",
]
# Colonnes métier de la table unifiée (hors passenger_id, clé primaire).
PASSENGER_BUSINESS_COLS = [
    "first_name", "last_name", "gender", "nationality", "email",
    "birth_date", "signup_date", "source_system",
]

# Genre : normalisation stricte, pas de valeur par défaut. Une valeur hors de cette table fait
# échouer le job plutôt que de produire un NULL silencieux (cf. consigne "pas de ELSE NULL").
GENDER_MAP = {"Male": "Male", "Female": "Female", "Homme": "Male", "Femme": "Female"}

SQL_TYPE_OVERRIDES = {"birth_date": "DATE", "signup_date": "DATE"}


def _select_expr(col: str) -> str:
    sql_type = SQL_TYPE_OVERRIDES.get(col)
    return f"CAST({col} AS {sql_type})" if sql_type else col


def _normalize_gender(series: pd.Series, source_name: str) -> pd.Series:
    unknown = sorted(set(series.unique()) - set(GENDER_MAP))
    if unknown:
        raise ValueError(
            f"Valeur(s) de genre inattendue(s) dans {source_name} : {unknown}. "
            f"Valeurs acceptées : {sorted(GENDER_MAP)}."
        )
    return series.map(GENDER_MAP)


def _parse_date_strict(series: pd.Series, fmt: str, col_name: str, source_name: str) -> pd.Series:
    """Convertit en ISO (YYYY-MM-DD) selon un format explicite ; échoue sur toute valeur invalide
    (`errors="raise"`, le défaut de `pd.to_datetime`) plutôt que de produire un NULL silencieux.
    """
    try:
        parsed = pd.to_datetime(series, format=fmt, errors="raise")
    except (ValueError, TypeError) as exc:
        raise ValueError(
            f"Date invalide dans {source_name}.{col_name} (format attendu {fmt}) : {exc}"
        ) from exc
    return parsed.dt.strftime("%Y-%m-%d")


def _unify_en(df: pd.DataFrame) -> pd.DataFrame:
    return pd.DataFrame({
        "passenger_id": df["passenger_id"],
        "first_name": df["first_name"],
        "last_name": df["last_name"],
        "gender": _normalize_gender(df["gender"], "passengers_en"),
        "nationality": df["nationality"],
        "email": df["email"],
        "birth_date": _parse_date_strict(df["birth_date"], "%Y-%m-%d", "birth_date", "passengers_en"),
        "signup_date": _parse_date_strict(df["signup_date"], "%Y-%m-%d", "signup_date", "passengers_en"),
        "source_system": "EN",
    })


def _unify_fr(df: pd.DataFrame) -> pd.DataFrame:
    return pd.DataFrame({
        "passenger_id": df["id_passager"],
        "first_name": df["prenom"],
        "last_name": df["nom"],
        "gender": _normalize_gender(df["genre"], "passengers_fr"),
        "nationality": df["nationalite"],
        "email": df["email"],
        "birth_date": _parse_date_strict(df["date_naissance"], "%d/%m/%Y", "date_naissance", "passengers_fr"),
        "signup_date": _parse_date_strict(df["date_inscription"], "%d/%m/%Y", "date_inscription", "passengers_fr"),
        "source_system": "FR",
    })


def _snapshot_files(day: date = None, init: bool = False):
    if init:
        return "init", "passengers_en.csv", "passengers_fr.csv"
    assert day is not None
    return "2025-09", f"passengers_en_{day.isoformat()}.csv", f"passengers_fr_{day.isoformat()}.csv"


def ingest_bronze(day: date = None, init: bool = False):
    """Télécharge les deux snapshots (EN et FR) du jour (ou de init/) vers bronze/."""
    subdir, en_filename, fr_filename = _snapshot_files(day, init)
    fetch_csv(subdir, en_filename)
    fetch_csv(subdir, fr_filename)


def create_silver_table(con):
    con.execute("""
        CREATE TABLE IF NOT EXISTS silver_passengers (
            passenger_id VARCHAR PRIMARY KEY,
            first_name VARCHAR,
            last_name VARCHAR,
            gender VARCHAR,
            nationality VARCHAR,
            email VARCHAR,
            birth_date DATE,
            signup_date DATE,
            source_system VARCHAR,
            is_active BOOLEAN,
            deleted_date DATE,
            insert_timestamp TIMESTAMP,
            update_timestamp TIMESTAMP
        )
    """)


def ingest_silver(day: date = None, init: bool = False):
    """Relit les deux snapshots EN/FR depuis bronze/ (jamais de téléchargement), les unifie et
    les upsert dans silver_passengers."""
    snapshot_date = date(2025, 8, 31) if init else day
    day_label = "init" if init else day.isoformat()

    con = get_connection()
    try:
        create_silver_table(con)

        # Watermark : cf. ingest_airports.py pour la justification détaillée.
        if not check_watermark(con, ENTITY_NAME, snapshot_date, day_label):
            return

        subdir, en_filename, fr_filename = _snapshot_files(day, init)
        # Les deux fichiers sont requis : read_bronze_csv échoue bruyamment si l'un manque.
        en_df = read_bronze_csv(subdir, en_filename)
        fr_df = read_bronze_csv(subdir, fr_filename)
        validate_columns(en_df, PASSENGER_EN_COLS, "passengers_en")
        validate_columns(fr_df, PASSENGER_FR_COLS, "passengers_fr")

        # Les deux sources ont des séquences d'id globales distinctes (cf. exploration) : une
        # collision le même jour est un signal de corruption de la source, pas un cas normal.
        collisions = set(en_df["passenger_id"]) & set(fr_df["id_passager"])
        if collisions:
            raise ValueError(
                f"passenger_id présents dans passengers_en ET passengers_fr le même jour : "
                f"{sorted(collisions)}."
            )

        snapshot = pd.concat([_unify_en(en_df), _unify_fr(fr_df)], ignore_index=True)

        # Garde-fou de volume : un fichier vide/tronqué désactiverait en masse des lignes valides.
        check_deactivation_ratio(
            con, "silver_passengers", "passenger_id", set(snapshot["passenger_id"]), ENTITY_NAME
        )

        con.register("snapshot", snapshot)
        try:
            # Même pattern que flights (option b) : le DO UPDATE ne se déclenche que si une
            # colonne métier diffère ou si la ligne était inactive.
            insert_cols_sql = ", ".join(PASSENGER_BUSINESS_COLS)
            select_cols_sql = ", ".join(_select_expr(c) for c in PASSENGER_BUSINESS_COLS)
            set_clause = ", ".join(f"{c} = excluded.{c}" for c in PASSENGER_BUSINESS_COLS)
            set_clause += ", is_active = true, deleted_date = NULL, update_timestamp = now()"
            where_clause = " OR ".join(
                f"silver_passengers.{c} IS DISTINCT FROM excluded.{c}" for c in PASSENGER_BUSINESS_COLS
            )
            where_clause += " OR silver_passengers.is_active = false"

            con.execute("BEGIN TRANSACTION")
            con.execute(f"""
                INSERT INTO silver_passengers (
                    passenger_id, {insert_cols_sql}, is_active, deleted_date,
                    insert_timestamp, update_timestamp
                )
                SELECT passenger_id, {select_cols_sql}, true, NULL, now(), now()
                FROM snapshot
                ON CONFLICT (passenger_id) DO UPDATE SET {set_clause}
                WHERE {where_clause}
            """)

            # Même logique de désactivation qu'airports/flights : seules les lignes encore
            # actives et absentes du snapshot (EN+FR) du jour sont désactivées.
            con.execute(
                """
                UPDATE silver_passengers SET is_active = false, deleted_date = ?, update_timestamp = now()
                WHERE is_active = true AND passenger_id NOT IN (SELECT passenger_id FROM snapshot)
                """,
                [snapshot_date],
            )
            advance_watermark(con, ENTITY_NAME, snapshot_date)
            con.execute("COMMIT")
        except Exception:
            con.execute("ROLLBACK")
            raise
        finally:
            con.unregister("snapshot")
    finally:
        con.close()


def ingest_gold():
    # TODO : reconstruire la/les table(s) de gold avec les données passengers à partir de silver_passengers
    raise NotImplementedError


def init():
    ingest_bronze(init=True)
    ingest_silver(init=True)
    ingest_gold()
    print("Passagers (init) ingérés.")


if __name__ == "__main__":
    init()
