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
    sql_cast_expr,
    validate_columns,
    warn,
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


def _snapshot_file(day: date | None = None, init: bool = False):
    if init:
        return "init", "flights.csv"
    assert day is not None
    return "2025-09", f"flights_{day.isoformat()}.csv"


def ingest_bronze(day: date | None = None, init: bool = False):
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
            select_cols_sql = ", ".join(sql_cast_expr(c, SQL_TYPE_OVERRIDES) for c in FLIGHT_COLS)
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


def _check_no_ambiguous_duration(con):
    """Bloquant, avant toute écriture : si arrival_time == departure_time, la durée serait
    ambiguë (0 minute ou vol de nuit de 24h, impossible à trancher sans information
    supplémentaire). Vérifié sur l'exploration : 0 cas sur l'ensemble du jeu de données, mais le
    contrôle reste nécessaire pour détecter une dérive future."""
    count = con.execute(
        "SELECT count(*) FROM silver_flights WHERE arrival_time = departure_time"
    ).fetchone()[0]
    if count:
        raise ValueError(
            f"{count} vol(s) avec arrival_time = departure_time : durée de vol ambiguë. "
            f"Chargement de dim_flight refusé, rien n'a été écrit."
        )


def _check_duration_quality(con):
    """Contrôle bloquant (défensif) : duration_minutes doit être strictement positif — garanti
    par construction dès que arrival_time != departure_time (cf. _check_no_ambiguous_duration),
    ce contrôle vérifie que la garantie tient réellement sur les données chargées. Affiche
    min/max/médiane, et signale en avertissement (non bloquant) les vols hors de
    [Q1 - 1,5*IQR ; Q3 + 1,5*IQR] (règle du boxplot) : sur l'exploration, aucun vol ne dépasse ce
    seuil (durées entre 60 et 780 minutes, bornées par construction du jeu de données)."""
    min_d, max_d, med_d, q1, q3 = con.execute("""
        SELECT min(duration_minutes), max(duration_minutes), median(duration_minutes),
               quantile_cont(duration_minutes, 0.25), quantile_cont(duration_minutes, 0.75)
        FROM dim_flight
    """).fetchone()
    if min_d is not None and min_d <= 0:
        raise ValueError(
            f"dim_flight.duration_minutes <= 0 détecté (minimum {min_d}) alors que ce cas devrait "
            f"être exclu par construction : incohérence à investiguer."
        )
    print(f"dim_flight.duration_minutes : min={min_d} max={max_d} médiane={med_d}")
    if q1 is not None and q3 is not None:
        iqr = q3 - q1
        lo, hi = q1 - 1.5 * iqr, q3 + 1.5 * iqr
        outliers = con.execute(
            "SELECT count(*) FROM dim_flight WHERE duration_minutes < ? OR duration_minutes > ?",
            [lo, hi],
        ).fetchone()[0]
        if outliers:
            warn(
                ENTITY_NAME, "gold",
                f"{outliers} vol(s) avec une durée hors de [{lo:.0f}, {hi:.0f}] minutes "
                f"(règle du boxplot).",
            )


def ingest_gold():
    """Reconstruit dim_flight à partir de l'état courant de silver_flights, enrichie de
    duration_minutes (durée de vol en minutes) et is_overnight (vol franchissant minuit).

    Durée de vol : arrival_time - departure_time en minutes ; si arrival_time < departure_time,
    le vol franchit minuit (is_overnight = true) et on ajoute 24h (1 440 min) avant de calculer
    la différence — hypothèse nécessaire en l'absence de fuseau horaire dans la source (limite
    documentée dans DOCUMENTATION.md § 9). 27,2 % des vols actifs ont arrival_time < departure_time
    (cf. exploration) : un cas trop fréquent pour être une anomalie, c'est un vol de nuit normal.
    """
    con = get_connection()
    try:
        _check_no_ambiguous_duration(con)
        con.execute("BEGIN TRANSACTION")
        con.execute("""
            CREATE OR REPLACE TABLE dim_flight AS
            SELECT
                flight_id, flight_number, airline, origin_airport_id, destination_airport_id,
                flight_date, departure_time, arrival_time, aircraft_type,
                (arrival_time < departure_time) AS is_overnight,
                CASE WHEN arrival_time < departure_time
                     THEN date_diff('minute', departure_time, arrival_time) + 1440
                     ELSE date_diff('minute', departure_time, arrival_time)
                END AS duration_minutes,
                is_active, deleted_date, insert_timestamp, update_timestamp
            FROM silver_flights
        """)
        _check_duration_quality(con)
        con.execute("COMMIT")
    except Exception:
        con.execute("ROLLBACK")
        raise
    finally:
        con.close()


def init():
    ingest_bronze(init=True)
    ingest_silver(init=True)
    ingest_gold()
    print("Vols (init) ingérés.")


if __name__ == "__main__":
    init()
