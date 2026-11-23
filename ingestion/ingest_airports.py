"""
Exemple pour l'entité `airports` (la dimension la plus stable du jeu de données) : `ingest_silver`
et `ingest_gold` sont complets, sert de modèle pour les 3 scripts restants. `ingest_bronze` (et
`fetch_csv` dans `common.py`, dont elle dépend) sont à votre charge ici aussi — même sur cet
exemple : c'est simple, mais ça vaut le coup de l'écrire et de la comprendre vous-même plutôt que
de partir d'une ingestion déjà faite.

Découpé en 3 fonctions correspondant aux 3 couches du médaillon — un peu comme 3 tâches
distinctes qu'exécuterait un pipeline orchestré (cf. bonus Dagster) : chaque fonction relit ce
que la précédente a persisté (fichier bronze, puis table silver), elle ne reçoit jamais rien
directement d'un objet Python de l'étape d'avant.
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

ENTITY_NAME = "airports"

AIRPORT_COLS = ["iata_code", "airport_name", "city", "country"]


def _snapshot_file(day: date | None = None, init: bool = False):
    if init:
        return "init", "airports.csv"
    assert day is not None
    return "2025-09", f"airports_{day.isoformat()}.csv"


def ingest_bronze(day: date | None = None, init: bool = False):
    """Télécharge le snapshot du jour (ou de init/) vers bronze/."""
    subdir, filename = _snapshot_file(day, init)
    fetch_csv(subdir, filename)


def create_silver_table(con):
    # insert_timestamp / update_timestamp : colonnes techniques à reproduire sur TOUTES vos
    # tables silver (et, comme on le voit dans ingest_gold ci-dessous, elles suivent
    # automatiquement en gold puisqu'on y fait un simple `SELECT *` depuis le silver).
    # insert_timestamp = quand la ligne a été vue pour la première fois, ne change plus jamais.
    # update_timestamp = à chaque fois que la ligne est retouchée (upsert ou désactivation).
    # deleted_date = NULL tant que la ligne est active, puis figée à la date de désactivation.
    con.execute("""
        CREATE TABLE IF NOT EXISTS silver_airports (
            airport_id VARCHAR PRIMARY KEY,
            iata_code VARCHAR,
            airport_name VARCHAR,
            city VARCHAR,
            country VARCHAR,
            is_active BOOLEAN,
            deleted_date DATE,
            insert_timestamp TIMESTAMP,
            update_timestamp TIMESTAMP
        )
    """)


def ingest_silver(day: date = None, init: bool = False):
    """Relit le snapshot depuis bronze/ (jamais de téléchargement) et l'upsert dans silver_airports."""
    snapshot_date = date(2025, 8, 31) if init else day
    day_label = "init" if init else day.isoformat()

    con = get_connection()
    try:
        create_silver_table(con)

        # Watermark : un snapshot antérieur au dernier déjà appliqué est ignoré (avertissement,
        # aucune écriture, aucune exception) plutôt que de désactiver à tort des clés apparues
        # depuis (cf. DOCUMENTATION.md § 6). Vérifié avant même de lire le fichier bronze.
        if not check_watermark(con, ENTITY_NAME, snapshot_date, day_label):
            return

        subdir, filename = _snapshot_file(day, init)
        df = read_bronze_csv(subdir, filename)
        validate_columns(df, ["airport_id"] + AIRPORT_COLS, "airports")

        # Garde-fou de volume : un fichier vide/tronqué désactiverait en masse des lignes valides.
        check_deactivation_ratio(con, "silver_airports", "airport_id", set(df["airport_id"]), ENTITY_NAME)

        df = df.copy()
        df["is_active"] = True

        con.register("snapshot", df)
        try:
            # Upsert : on insère les nouvelles lignes, on met à jour celles dont la clé existe déjà.
            # insert_timestamp n'apparaît PAS dans le SET du conflit : sur un conflit (ligne déjà
            # connue), on veut garder sa valeur d'origine, pas l'écraser.
            # Option (b) : le DO UPDATE ne se déclenche que si au moins une colonne métier diffère
            # (IS DISTINCT FROM face aux NULL) ou si la ligne était inactive (réactivation). Rejouer
            # un jour sans changement réel laisse donc la ligne strictement identique,
            # update_timestamp compris — contrairement à un DO UPDATE sans WHERE, qui le
            # rafraîchirait à chaque passage.
            update_cols = AIRPORT_COLS
            set_clause = ", ".join(f"{c} = excluded.{c}" for c in update_cols)
            set_clause += ", is_active = true, deleted_date = NULL, update_timestamp = now()"
            where_clause = " OR ".join(
                f"silver_airports.{c} IS DISTINCT FROM excluded.{c}" for c in update_cols
            )
            where_clause += " OR silver_airports.is_active = false"

            con.execute("BEGIN TRANSACTION")
            con.execute(f"""
                INSERT INTO silver_airports (
                    airport_id, {", ".join(update_cols)}, is_active, deleted_date,
                    insert_timestamp, update_timestamp
                )
                SELECT airport_id, {", ".join(update_cols)}, is_active, NULL, now(), now()
                FROM snapshot
                ON CONFLICT (airport_id) DO UPDATE SET {set_clause}
                WHERE {where_clause}
            """)

            # Les aéroports absents du snapshot du jour ont disparu de la source : on les
            # désactive, sans jamais les supprimer physiquement (des réservations passées
            # peuvent déjà les référencer). deleted_date prend la date du jour où la disparition
            # est constatée, et ne bougera plus ensuite. Ne cible que les lignes encore actives :
            # une ligne déjà inactive ne doit pas voir son update_timestamp bouger pour rien
            # (même logique que l'option (b) ci-dessus, côté désactivation).
            con.execute(
                """
                UPDATE silver_airports SET is_active = false, deleted_date = ?, update_timestamp = now()
                WHERE is_active = true AND airport_id NOT IN (SELECT airport_id FROM snapshot)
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
    """Reconstruit dim_airport à partir de l'état courant de silver_airports."""
    con = get_connection()
    # SELECT * : insert_timestamp/update_timestamp suivent automatiquement en gold, sans rien
    # ajouter de spécifique ici.
    con.execute("CREATE OR REPLACE TABLE dim_airport AS SELECT * FROM silver_airports")
    con.close()


def init():
    ingest_bronze(init=True)
    ingest_silver(init=True)
    ingest_gold()
    print("Aéroports (init) ingérés.")


if __name__ == "__main__":
    init()
