"""
Ingestion de l'entité `bookings`. Contrairement aux trois autres entités (snapshots complets),
le fichier du jour est un DELTA IMMUABLE : chaque fichier journalier ne contient que les
réservations faites ce jour-là, et une réservation déjà vue ne doit jamais changer de valeur.
Stratégie de chargement : insert idempotent par `booking_id`, sans watermark ni désactivation
(cf. DOCUMENTATION.md § 6 pour la justification).
"""
from datetime import date

import pandas as pd

from common import (
    fetch_csv,
    fetch_id_status,
    get_connection,
    read_bronze_csv,
    sql_cast_expr,
    unexpected_values,
    validate_columns,
    warn,
)

ENTITY_NAME = "bookings"

BOOKING_COLS = [
    "passenger_id",
    "flight_id",
    "airport_id",
    "seat_class",
    "amount",
    "currency",
    "booking_date",
    "booking_channel",
]
BOOKING_SNAPSHOT_COLS = ["booking_id"] + BOOKING_COLS

# amount/booking_date arrivent en VARCHAR/float depuis le CSV ; CAST explicite au moment de
# l'INSERT (même logique que flights/passengers : un montant ne doit jamais être stocké en
# flottant, et CAST échoue plutôt que de masquer une date invalide).
SQL_TYPE_OVERRIDES = {"amount": "DECIMAL(10,2)", "booking_date": "DATE"}

# Valeurs observées pendant l'exploration (cf. CLAUDE.md § Décisions actées) : contrairement au
# genre des passagers, ce ne sont pas des dictionnaires fermés documentés par le dataset — une
# valeur inattendue est donc un avertissement, pas un rejet.
KNOWN_SEAT_CLASSES = {"Economy", "Premium Economy", "Business", "First"}
KNOWN_BOOKING_CHANNELS = {"website", "mobile_app", "call_center", "travel_agency"}


def _snapshot_file(day: date = None, init: bool = False):
    if init:
        return "init", "bookings.csv"
    assert day is not None
    return "2025-09", f"bookings_{day.isoformat()}.csv"


def ingest_bronze(day: date = None, init: bool = False):
    """Télécharge le delta bookings du jour (ou de init/) vers bronze/."""
    subdir, filename = _snapshot_file(day, init)
    fetch_csv(subdir, filename)


def create_silver_table(con):
    con.execute("""
        CREATE TABLE IF NOT EXISTS silver_bookings (
            booking_id VARCHAR PRIMARY KEY,
            passenger_id VARCHAR,
            flight_id VARCHAR,
            airport_id VARCHAR,
            seat_class VARCHAR,
            amount DECIMAL(10,2),
            currency VARCHAR,
            booking_date DATE,
            booking_channel VARCHAR,
            insert_timestamp TIMESTAMP,
            update_timestamp TIMESTAMP
        )
    """)


def _check_not_empty(df: pd.DataFrame, day_label: str) -> None:
    if len(df) == 0:
        raise ValueError(
            f"Fichier bookings vide pour {day_label} : 0 ligne, aucune réservation à ingérer."
        )


def _check_booking_dates(df: pd.DataFrame, day: date, init: bool, day_label: str) -> None:
    """Un fichier journalier ne doit contenir que les réservations de ce jour précis ; `init`
    (l'historique d'août) ne doit contenir que des dates d'août 2025 (cf. README du dataset)."""
    parsed = pd.to_datetime(df["booking_date"], format="%Y-%m-%d", errors="raise").dt.date
    if init:
        ok = parsed.map(lambda d: d.year == 2025 and d.month == 8)
        expected = "une date d'août 2025"
    else:
        ok = parsed == day
        expected = f"la date {day.isoformat()}"

    bad_ids = sorted(df.loc[~ok, "booking_id"])
    if bad_ids:
        raise ValueError(
            f"booking_date incohérente pour {day_label} : {len(bad_ids)} réservation(s) hors de "
            f"{expected} (ex. {bad_ids[:5]}). Un fichier journalier ne doit contenir que les "
            f"réservations qui lui correspondent."
        )


def _check_amount_positive(df: pd.DataFrame, day_label: str) -> None:
    bad = df.loc[df["amount"] <= 0, "booking_id"].tolist()
    if bad:
        raise ValueError(
            f"amount <= 0 pour {len(bad)} réservation(s) le {day_label} (ex. {sorted(bad)[:5]}) : "
            f"un montant de réservation doit être strictement positif."
        )


def _check_currency_known(con, df: pd.DataFrame, day_label: str) -> None:
    """dim_currency doit déjà exister (créée par `sql/init/dim_currency.sql`, exécutée par
    `run_month.py` avant toute ingestion) : une devise absente rendrait `amount_eur` incalculable
    en gold, donc bloquant dès le silver plutôt que d'échouer plus tard, plus loin du problème."""
    known = {row[0] for row in con.execute("SELECT currency FROM dim_currency").fetchall()}
    unknown = unexpected_values(df["currency"], known)
    if unknown:
        raise ValueError(
            f"Devise(s) absente(s) de dim_currency le {day_label} : {unknown}. amount_eur serait "
            f"incalculable en gold pour ces réservations."
        )


def _check_foreign_keys(
    df: pd.DataFrame,
    day_label: str,
    passenger_status: dict,
    flight_status: dict,
    airport_status: dict,
) -> None:
    """Bloquant, quel que soit le statut actif/inactif de la dimension référencée : une
    réservation peut légitimement pointer vers un vol depuis désactivé, mais pas vers un id qui
    n'a jamais existé."""
    for fk_col, status, dim_label in [
        ("passenger_id", passenger_status, "passengers"),
        ("flight_id", flight_status, "flights"),
        ("airport_id", airport_status, "airports"),
    ]:
        missing = sorted(set(df[fk_col].unique()) - set(status.keys()))
        if missing:
            raise ValueError(
                f"{fk_col} référencé par des réservations du {day_label} mais absent de "
                f"silver_{dim_label} (actif ou non) : {missing[:5]}"
                f"{'...' if len(missing) > 5 else ''} ({len(missing)} au total)."
            )


def _check_immutable(con, df: pd.DataFrame, day_label: str) -> None:
    """Bloquant : un `booking_id` déjà présent en silver avec un contenu différent viole le
    contrat d'immuabilité de la source (bookings est un delta, jamais corrigé a posteriori). Un
    contenu identique est un simple rejeu, laissé à l'INSERT ... ON CONFLICT DO NOTHING."""
    booking_ids = df["booking_id"].tolist()
    placeholders = ", ".join(["?"] * len(booking_ids))
    rows = con.execute(
        f"SELECT booking_id, {', '.join(BOOKING_COLS)} FROM silver_bookings "
        f"WHERE booking_id IN ({placeholders})",
        booking_ids,
    ).fetchall()
    if not rows:
        return

    existing = pd.DataFrame(rows, columns=["booking_id"] + BOOKING_COLS)
    existing["amount"] = existing["amount"].astype(float)

    snapshot = df[["booking_id"] + BOOKING_COLS].copy()
    snapshot["booking_date"] = pd.to_datetime(snapshot["booking_date"]).dt.date

    merged = existing.merge(snapshot, on="booking_id", suffixes=("_silver", "_snapshot"))
    diff_mask = pd.Series(False, index=merged.index)
    for col in BOOKING_COLS:
        diff_mask |= merged[f"{col}_silver"] != merged[f"{col}_snapshot"]

    conflicting_ids = sorted(merged.loc[diff_mask, "booking_id"])
    if conflicting_ids:
        raise ValueError(
            f"booking_id déjà présent avec un contenu différent le {day_label} : "
            f"{conflicting_ids[:5]}{'...' if len(conflicting_ids) > 5 else ''} "
            f"({len(conflicting_ids)} au total). bookings est un delta immuable : une réservation "
            f"existante ne doit jamais changer de valeur."
        )


def _warn_soft_checks(
    con,
    df: pd.DataFrame,
    day_label: str,
    passenger_status: dict,
    flight_status: dict,
    airport_status: dict,
) -> None:
    """Avertissements non bloquants : dépendent d'attributs d'autres dimensions qui peuvent avoir
    changé après la réservation (vol modifié, dimension désactivée depuis) — comptés et affichés,
    jamais bloquants (cf. DOCUMENTATION.md § 7)."""
    flights = pd.DataFrame(
        con.execute(
            "SELECT flight_id, origin_airport_id, flight_date FROM silver_flights"
        ).fetchall(),
        columns=["flight_id", "origin_airport_id", "flight_date"],
    )
    merged = df.merge(flights, on="flight_id", how="left")
    booking_dates = pd.to_datetime(merged["booking_date"]).dt.date

    airport_mismatch = int((merged["airport_id"] != merged["origin_airport_id"]).sum())
    date_after_flight = int((booking_dates > merged["flight_date"]).sum())
    inactive_ref = int((
        df["passenger_id"].map(passenger_status).eq(False)
        | df["flight_id"].map(flight_status).eq(False)
        | df["airport_id"].map(airport_status).eq(False)
    ).sum())
    unknown_seat_class = unexpected_values(df["seat_class"], KNOWN_SEAT_CLASSES)
    unknown_channel = unexpected_values(df["booking_channel"], KNOWN_BOOKING_CHANNELS)

    if airport_mismatch:
        warn(
            ENTITY_NAME, day_label,
            f"{airport_mismatch} réservation(s) avec airport_id différent de l'origin_airport_id "
            f"du vol réservé.",
        )
    if date_after_flight:
        warn(
            ENTITY_NAME, day_label,
            f"{date_after_flight} réservation(s) avec booking_date postérieure au flight_date du "
            f"vol réservé.",
        )
    if inactive_ref:
        warn(
            ENTITY_NAME, day_label,
            f"{inactive_ref} réservation(s) référençant une dimension désactivée (passager, vol "
            f"ou aéroport).",
        )
    if unknown_seat_class:
        warn(
            ENTITY_NAME, day_label,
            f"seat_class hors des valeurs observées en exploration : {unknown_seat_class}.",
        )
    if unknown_channel:
        warn(
            ENTITY_NAME, day_label,
            f"booking_channel hors des valeurs observées en exploration : {unknown_channel}.",
        )


def ingest_silver(day: date = None, init: bool = False):
    """Relit le delta du jour depuis bronze/ (jamais de téléchargement) et l'insère dans
    silver_bookings. Ni watermark ni désactivation : contrairement aux snapshots complets, un
    delta immuable est insensible à l'ordre de rejeu (cf. DOCUMENTATION.md § 6)."""
    day_label = "init" if init else day.isoformat()

    con = get_connection()
    try:
        create_silver_table(con)

        subdir, filename = _snapshot_file(day, init)
        df = read_bronze_csv(subdir, filename)
        validate_columns(df, BOOKING_SNAPSHOT_COLS, "bookings")

        _check_not_empty(df, day_label)
        _check_booking_dates(df, day, init, day_label)
        _check_amount_positive(df, day_label)
        _check_currency_known(con, df, day_label)

        passenger_status = fetch_id_status(con, "silver_passengers", "passenger_id")
        flight_status = fetch_id_status(con, "silver_flights", "flight_id")
        airport_status = fetch_id_status(con, "silver_airports", "airport_id")
        _check_foreign_keys(df, day_label, passenger_status, flight_status, airport_status)

        _check_immutable(con, df, day_label)
        _warn_soft_checks(con, df, day_label, passenger_status, flight_status, airport_status)

        insert_cols_sql = ", ".join(BOOKING_COLS)
        select_cols_sql = ", ".join(sql_cast_expr(c, SQL_TYPE_OVERRIDES) for c in BOOKING_COLS)

        con.register("snapshot", df)
        try:
            # Insert idempotent : un booking_id déjà présent a nécessairement un contenu
            # identique à ce stade (_check_immutable aurait déjà échoué sinon) ; DO NOTHING
            # l'ignore silencieusement, sans retoucher insert_timestamp/update_timestamp.
            con.execute("BEGIN TRANSACTION")
            con.execute(f"""
                INSERT INTO silver_bookings (
                    booking_id, {insert_cols_sql}, insert_timestamp, update_timestamp
                )
                SELECT booking_id, {select_cols_sql}, now(), now()
                FROM snapshot
                ON CONFLICT (booking_id) DO NOTHING
            """)
            con.execute("COMMIT")
        except Exception:
            con.execute("ROLLBACK")
            raise
        finally:
            con.unregister("snapshot")
    finally:
        con.close()


def ingest_gold():
    # TODO : reconstruire la/les table(s) de gold avec les données booking à partir de silver_bookings.
    raise NotImplementedError


def init():
    ingest_bronze(init=True)
    ingest_silver(init=True)
    ingest_gold()
    print("Réservations (init) ingérés.")


if __name__ == "__main__":
    init()
