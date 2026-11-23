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


def get_connection() -> duckdb.DuckDBPyConnection:
    return duckdb.connect(DB_PATH)
