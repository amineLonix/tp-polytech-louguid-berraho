"""
Utilitaires partagés par les scripts d'ingestion. `get_connection` est fourni tel quel ;
`fetch_csv` télécharge le brut vers `bronze/` (une seule fois) et le relit depuis le disque.
"""
import os
import urllib.error
import urllib.request

import duckdb
import pandas as pd

BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
BRONZE_DIR = os.path.join(BASE_DIR, "bronze")
DB_PATH = os.path.join(BASE_DIR, "warehouse.duckdb")
RAW_BASE = "https://raw.githubusercontent.com/kevinl75/tp-polytech-dataset/main"


def fetch_csv(subdir: str, filename: str) -> pd.DataFrame:
    """Renvoie le contenu de <subdir>/<filename> sous forme de DataFrame pandas.

    Télécharge le fichier vers BRONZE_DIR/<subdir>/<filename> s'il n'y est pas déjà (écriture
    atomique via un fichier temporaire puis `os.replace`, pour ne jamais laisser de fichier
    partiel en bronze si le téléchargement est interrompu), puis le relit toujours depuis le
    disque : bronze ne contient que des octets stockés tels que reçus, sans transformation.
    """
    target_path = os.path.join(BRONZE_DIR, subdir, filename)

    if not os.path.exists(target_path):
        url = f"{RAW_BASE}/{subdir}/{filename}"
        try:
            with urllib.request.urlopen(url, timeout=30) as response:
                data = response.read()
        except urllib.error.URLError as exc:
            raise RuntimeError(f"Échec du téléchargement de {url} : {exc}") from exc

        if not data:
            raise RuntimeError(f"Fichier vide téléchargé depuis {url}")

        os.makedirs(os.path.dirname(target_path), exist_ok=True)
        tmp_path = target_path + ".tmp"
        with open(tmp_path, "wb") as f:
            f.write(data)
        os.replace(tmp_path, target_path)

    return pd.read_csv(target_path)


def read_bronze_csv(subdir: str, filename: str) -> pd.DataFrame:
    """Relit un CSV déjà présent dans `bronze/`, sans jamais télécharger.

    Réservée aux `ingest_silver` : la couche silver ne doit dépendre que de ce que `ingest_bronze`
    a déjà persisté sur disque, jamais du réseau. Échoue explicitement si le fichier est absent
    (au lieu de retomber sur `fetch_csv` et de télécharger silencieusement depuis silver).
    """
    target_path = os.path.join(BRONZE_DIR, subdir, filename)
    if not os.path.exists(target_path):
        raise FileNotFoundError(
            f"Fichier bronze absent : {target_path}. "
            f"Lancez ingest_bronze pour ce jour avant ingest_silver."
        )
    return pd.read_csv(target_path)


def validate_columns(df: pd.DataFrame, expected_cols: list, entity_name: str) -> None:
    """Échoue bruyamment si les colonnes du snapshot ne correspondent pas exactement à l'attendu.

    Évite tout `SELECT *` implicite sur la source : une colonne manquante ou en trop (dérive de
    schéma côté source) doit stopper l'ingestion plutôt que charger un schéma partiel en silence.
    """
    actual_cols = list(df.columns)
    missing = [c for c in expected_cols if c not in actual_cols]
    extra = [c for c in actual_cols if c not in expected_cols]
    if missing or extra:
        raise ValueError(
            f"Dérive de schéma détectée sur {entity_name} : "
            f"colonnes manquantes {missing}, colonnes inattendues {extra}. "
            f"Colonnes attendues : {expected_cols}."
        )


def get_connection() -> duckdb.DuckDBPyConnection:
    return duckdb.connect(DB_PATH)


def sql_cast_expr(col: str, type_overrides: dict, prefix: str = "") -> str:
    """Expression SQL pour sélectionner `col` (éventuellement préfixée, ex. "s." pour un alias de
    jointure), avec un `CAST` explicite si `col` a un type cible dans `type_overrides`.

    Mutualisé entre `flights` (`flight_date`/`departure_time`/`arrival_time`), `passengers`
    (`birth_date`/`signup_date`) et `bookings` (`amount`/`booking_date`) : ces colonnes arrivent en
    VARCHAR depuis le CSV. `CAST` est volontaire plutôt que `TRY_CAST` : il échoue sur une valeur
    non convertible au lieu de renvoyer `NULL` en silence — on veut détecter une dérive de format,
    pas la masquer.
    """
    sql_type = type_overrides.get(col)
    expr = f"{prefix}{col}"
    return f"CAST({expr} AS {sql_type})" if sql_type else expr


def unexpected_values(series: pd.Series, allowed) -> list:
    """Renvoie, triées, les valeurs de `series` absentes de `allowed`. Liste vide si tout est
    conforme. Laisse l'appelant décider s'il s'agit d'un contrôle bloquant (ex. le genre des
    passagers, dictionnaire fermé) ou d'un simple avertissement (ex. `seat_class`/`booking_channel`
    des bookings)."""
    return sorted(set(series.unique()) - set(allowed))


def fetch_id_status(con, table: str, id_col: str) -> dict:
    """Renvoie `{id: is_active}` pour toutes les lignes de `table`, actives et inactives.

    Base commune à deux contrôles sur les bookings : existence d'une clé (bloquant, qu'elle soit
    active ou non) et référence à une ligne désactivée (avertissement) — une seule lecture répond
    aux deux questions.
    """
    rows = con.execute(f"SELECT {id_col}, is_active FROM {table}").fetchall()
    return {row[0]: row[1] for row in rows}


def warn(entity_name: str, day_label: str, message: str) -> None:
    """Émet un avertissement non bloquant sur la sortie standard, dans un format uniforme
    (`WARNING [entité] jour : message`) partagé par tous les contrôles non bloquants du pipeline
    (watermark compris, cf. `check_watermark` ci-dessous)."""
    print(f"WARNING [{entity_name}] {day_label} : {message}")


# --- Watermark de traitement -------------------------------------------------------------
#
# Les ingest_silver de type "snapshot complet" (airports, flights, passengers) comparent le
# snapshot du jour à l'état COURANT du silver (cf. Décisions actées) : c'est idempotent pour
# rejouer le jour déjà traité, mais pas pour rejouer un jour antérieur après des jours plus
# récents (un snapshot périmé ne contient pas les clés apparues depuis, qui se retrouvent
# désactivées à tort). Le watermark mémorise, par entité, la date du dernier snapshot
# effectivement appliqué, pour détecter et refuser ce cas sans jamais lever d'exception
# (afin que run_month.py puisse continuer sur les jours suivants).


def create_watermark_table(con) -> None:
    con.execute("""
        CREATE TABLE IF NOT EXISTS pipeline_watermark (
            entity VARCHAR PRIMARY KEY,
            last_snapshot_date DATE,
            insert_timestamp TIMESTAMP,
            update_timestamp TIMESTAMP
        )
    """)


def get_watermark(con, entity: str):
    """Renvoie la date du dernier snapshot appliqué pour `entity`, ou None si jamais traité."""
    create_watermark_table(con)
    row = con.execute(
        "SELECT last_snapshot_date FROM pipeline_watermark WHERE entity = ?", [entity]
    ).fetchone()
    return row[0] if row else None


def advance_watermark(con, entity: str, snapshot_date) -> None:
    """Avance le watermark de `entity` à `snapshot_date`.

    À appeler dans la MÊME transaction que le chargement du jour (watermark et données doivent
    avancer ensemble, ou pas du tout si le chargement échoue). Option (b) comme sur les tables
    silver : ne touche `update_timestamp` que si la date change réellement, pour rester
    strictement idempotent sur un rejeu du jour déjà traité.
    """
    create_watermark_table(con)
    con.execute(
        """
        INSERT INTO pipeline_watermark (entity, last_snapshot_date, insert_timestamp, update_timestamp)
        VALUES (?, ?, now(), now())
        ON CONFLICT (entity) DO UPDATE SET
            last_snapshot_date = excluded.last_snapshot_date,
            update_timestamp = now()
        WHERE pipeline_watermark.last_snapshot_date IS DISTINCT FROM excluded.last_snapshot_date
        """,
        [entity, snapshot_date],
    )


def check_watermark(con, entity: str, snapshot_date, day_label: str) -> bool:
    """Renvoie False (et journalise un avertissement) si `snapshot_date` est antérieure au
    watermark déjà atteint pour `entity` : ce jour ne doit être ni lu, ni écrit, ni lever
    d'exception — juste être ignoré pour laisser le pipeline continuer. Renvoie True sinon
    (jour plus récent que le watermark, ou égal : rejeu normal, idempotent).
    """
    watermark = get_watermark(con, entity)
    if watermark is not None and snapshot_date < watermark:
        warn(
            entity,
            day_label,
            f"snapshot ({snapshot_date}) antérieur au watermark {watermark} : ignoré, aucune "
            f"écriture. Pour corriger ce jour, supprimez warehouse.duckdb et rejouez depuis "
            f"bronze (bronze/ est la source de vérité).",
        )
        return False
    return True


# --- Garde-fou de volume ------------------------------------------------------------------
#
# Un fichier source vide ou tronqué ferait désactiver en masse des lignes valides (tout ce qui
# n'apparaît plus dans un snapshot "cassé" est vu comme disparu). Seuil fixé à 20 % : sur
# l'exploration, la pire désactivation observée en un seul jour est largement sous ce seuil
# (18 vols désactivés sur tout le mois de septembre, jamais plus d'une poignée le même jour) ;
# 20 % laisse une marge confortable tout en bloquant un fichier vide ou quasi vide, qui
# désactiverait une proportion largement supérieure.
MAX_DEACTIVATION_RATIO = 0.20


def check_deactivation_ratio(con, table: str, id_col: str, snapshot_ids: set, entity_name: str) -> None:
    """Échoue bruyamment (ValueError) si appliquer le snapshot désactiverait une proportion
    anormale des lignes actuellement actives de `table`. Lecture seule : à appeler AVANT toute
    écriture, pour que l'échec ne laisse aucun état partiel.
    """
    active_ids = {
        row[0] for row in con.execute(f"SELECT {id_col} FROM {table} WHERE is_active = true").fetchall()
    }
    if not active_ids:
        return
    would_deactivate = active_ids - snapshot_ids
    ratio = len(would_deactivate) / len(active_ids)
    if ratio > MAX_DEACTIVATION_RATIO:
        raise ValueError(
            f"Garde-fou de volume déclenché sur {entity_name} : le snapshot désactiverait "
            f"{len(would_deactivate)}/{len(active_ids)} lignes actives ({ratio:.1%} > "
            f"{MAX_DEACTIVATION_RATIO:.0%}). Chargement refusé, rien n'a été écrit."
        )
