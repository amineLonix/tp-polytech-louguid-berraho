"""
Ingestion de l'entité `flights`, sur le modèle de `ingest_airports.py` (snapshot complet →
upsert + désactivation, option (b) pour les timestamps).
"""
from datetime import date

from common import (
    advance_watermark,
    check_deactivation_ratio,
    check_watermark,
    fetch_csv,
    get_connection,
    read_bronze_csv,
    validate_columns,
)

ENTITY_NAME = "flights"

FLIGHT_COLS = [
    "flight_number",
    "airline",
    "origin_airport_id",
    "destination_airport_id",
    "flight_date",
    "departure_time",
    "arrival_time",
    "aircraft_type",
]
FLIGHT_SNAPSHOT_COLS = ["flight_id"] + FLIGHT_COLS

# flight_date/departure_time/arrival_time arrivent en VARCHAR depuis le CSV ; on les caste
# explicitement vers DATE/TIME au moment de l'INSERT. DuckDB échoue sur un CAST invalide (il ne
# renvoie pas NULL en silence comme le ferait TRY_CAST) : c'est le comportement voulu pour détecter
# une dérive de format plutôt que la masquer.
SQL_TYPE_OVERRIDES = {
    "flight_date": "DATE",
    "departure_time": "TIME",
    "arrival_time": "TIME",
}


def _select_expr(col: str) -> str:
    sql_type = SQL_TYPE_OVERRIDES.get(col)
    return f"CAST({col} AS {sql_type})" if sql_type else col


def _snapshot_file(day: date = None, init: bool = False):
    if init:
        return "init", "flights.csv"
    assert day is not None
    return "2025-09", f"flights_{day.isoformat()}.csv"


def ingest_bronze(day: date = None, init: bool = False):
    """Télécharge le snapshot flights du jour (ou de init/) vers bronze/."""
    subdir, filename = _snapshot_file(day, init)
    fetch_csv(subdir, filename)


def create_silver_table(con):
    con.execute("""
        CREATE TABLE IF NOT EXISTS silver_flights (
            flight_id VARCHAR PRIMARY KEY,
            flight_number VARCHAR,
            airline VARCHAR,
            origin_airport_id VARCHAR,
            destination_airport_id VARCHAR,
            flight_date DATE,
            departure_time TIME,
            arrival_time TIME,
            aircraft_type VARCHAR,
            is_active BOOLEAN,
            deleted_date DATE,
            insert_timestamp TIMESTAMP,
            update_timestamp TIMESTAMP
        )
    """)


def ingest_silver(day: date = None, init: bool = False):
    """Relit le snapshot depuis bronze/ (jamais de téléchargement) et l'upsert dans silver_flights."""
    snapshot_date = date(2025, 8, 31) if init else day
    day_label = "init" if init else day.isoformat()

    con = get_connection()
    try:
        create_silver_table(con)

        # Watermark : cf. ingest_airports.py pour la justification détaillée.
        if not check_watermark(con, ENTITY_NAME, snapshot_date, day_label):
            return

        subdir, filename = _snapshot_file(day, init)
        df = read_bronze_csv(subdir, filename)
        validate_columns(df, FLIGHT_SNAPSHOT_COLS, "flights")

        # Garde-fou de volume : un fichier vide/tronqué désactiverait en masse des lignes valides.
        check_deactivation_ratio(con, "silver_flights", "flight_id", set(df["flight_id"]), ENTITY_NAME)

        con.register("snapshot", df)
        try:
            # Même pattern qu'airports (option b) : le DO UPDATE ne se déclenche que si une
            # colonne métier diffère ou si la ligne était inactive. insert_cols_sql fixe l'ordre
            # des colonnes ; select_cols_sql applique le CAST DATE/TIME nécessaire sur les mêmes
            # colonnes, dans le même ordre, pour que l'INSERT reste positionnel et cohérent.
            insert_cols_sql = ", ".join(FLIGHT_COLS)
            select_cols_sql = ", ".join(_select_expr(c) for c in FLIGHT_COLS)
            set_clause = ", ".join(f"{c} = excluded.{c}" for c in FLIGHT_COLS)
            set_clause += ", is_active = true, deleted_date = NULL, update_timestamp = now()"
            where_clause = " OR ".join(
                f"silver_flights.{c} IS DISTINCT FROM excluded.{c}" for c in FLIGHT_COLS
            )
            where_clause += " OR silver_flights.is_active = false"

            con.execute("BEGIN TRANSACTION")
            con.execute(f"""
                INSERT INTO silver_flights (
                    flight_id, {insert_cols_sql}, is_active, deleted_date,
                    insert_timestamp, update_timestamp
                )
                SELECT flight_id, {select_cols_sql}, true, NULL, now(), now()
                FROM snapshot
                ON CONFLICT (flight_id) DO UPDATE SET {set_clause}
                WHERE {where_clause}
            """)

            # Même logique de désactivation qu'airports : seules les lignes encore actives et
            # absentes du snapshot du jour sont désactivées, jamais supprimées physiquement (des
            # réservations peuvent déjà référencer le vol).
            con.execute(
                """
                UPDATE silver_flights SET is_active = false, deleted_date = ?, update_timestamp = now()
                WHERE is_active = true AND flight_id NOT IN (SELECT flight_id FROM snapshot)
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
    # TODO : reconstruire la/les table(s) de gold avec les données flights à partir de silver_flights
    raise NotImplementedError


def init():
    ingest_bronze(init=True)
    ingest_silver(init=True)
    ingest_gold()
    print("Vols (init) ingérés.")


if __name__ == "__main__":
    init()
