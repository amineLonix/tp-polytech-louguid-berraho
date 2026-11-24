# GUIDE_LANCEMENT.md — Lancer le projet pas à pas

Toutes les commandes ci-dessous ont été vérifiées par exécution complète dans un clone isolé du
repo (Windows, Git Bash, Python 3.12.10, pandas 3.1.1, duckdb 2.0.1 — versions installées sans
épinglage).

## Prérequis

- Python 3.10 ou supérieur (testé avec 3.12.10).
- `git`.
- Accès internet vers `raw.githubusercontent.com` : le pipeline télécharge les CSV sources depuis
  ce domaine au premier lancement.

## Étapes

1. **Cloner le repo**
   ```bash
   git clone <url-du-repo>
   cd tp-polytech-louguid-berraho
   ```

2. **Créer et activer l'environnement virtuel**

   Git Bash (Windows) / Linux / macOS :
   ```bash
   python -m venv venv
   source venv/Scripts/activate      # Linux/macOS : source venv/bin/activate
   ```
   PowerShell (Windows) :
   ```powershell
   python -m venv venv
   .\venv\Scripts\Activate.ps1
   ```

3. **Installer les dépendances**
   ```bash
   pip install -r requirements.txt
   ```
   Installe uniquement `pandas` et `duckdb`.

4. **Lancer le pipeline, depuis la racine du repo**
   ```bash
   python ingestion/run_month.py
   ```

## Ce qu'on doit voir

Le script télécharge 155 fichiers CSV vers `bronze/`, construit `warehouse.duckdb`, puis traite
`init` et chacun des 30 jours de septembre 2025, couche par couche (bronze → silver → gold).

- Une ligne `Init ingérée.`, puis une ligne `2025-09-01 ingéré.` … `2025-09-30 ingéré.`.
- **Durée observée** (machine de test) : environ **1 min 30 à 2 min** pour le tout premier
  lancement (téléchargement complet des 155 fichiers) ; **30 à 45 secondes** pour les lancements
  suivants, une fois `bronze/` déjà présent.
- **0 ligne `WARNING`** sur ce premier lancement (entrepôt vide, jours traités dans l'ordre
  chronologique).

## Vérifier le résultat

```bash
python -c "
import duckdb
con = duckdb.connect('warehouse.duckdb')
for t in ['dim_airport','dim_flight','dim_passenger','dim_date','fact_booking','agg_revenue_daily_airline']:
    print(t, con.execute(f'SELECT count(*) FROM {t}').fetchone()[0])
print('amount_eur total', con.execute('SELECT round(sum(amount_eur),2) FROM fact_booking').fetchone()[0])
"
```

Valeurs attendues après `init` + les 30 jours de septembre 2025 :

| Table | Lignes attendues |
|---|---|
| `dim_airport` | 81 |
| `dim_flight` | 714 (dont 18 inactifs) |
| `dim_passenger` | 2 221 |
| `dim_date` | 73 |
| `fact_booking` | 38 930 |
| `agg_revenue_daily_airline` | 925 |
| CA total (`SUM(amount_eur)`) | 13 816 123,96 EUR |

## Interroger l'entrepôt

Exemple sur `fact_booking` (répartition des réservations par classe de cabine) :
```bash
python -c "
import duckdb
con = duckdb.connect('warehouse.duckdb')
print(con.execute('SELECT seat_class, count(*) AS nb FROM fact_booking GROUP BY 1 ORDER BY 2 DESC').df())
"
```

Exemple sur l'agrégat (chiffre d'affaires par compagnie) :
```bash
python -c "
import duckdb
con = duckdb.connect('warehouse.duckdb')
print(con.execute('SELECT airline, round(sum(revenue_eur),2) AS ca FROM agg_revenue_daily_airline GROUP BY 1 ORDER BY 2 DESC LIMIT 5').df())
"
```

D'autres idées de requêtes d'analyse (CA par devise, top aéroports, durée de vol par compagnie,
etc.) sont dans `sql/analysis/queries_analyse.sql`.

## Relancer

**Sur un entrepôt déjà rempli** (`python ingestion/run_month.py` une deuxième fois, sans rien
supprimer) : le pipeline est idempotent, **aucune donnée ne change**, mais des avertissements
apparaissent (**119** sur l'exécution de vérification) — attendus et sans conséquence :

- la plupart viennent du **watermark** : chaque jour déjà traité est antérieur au dernier
  snapshot connu pour `airports`/`flights`/`passengers`, donc ignoré sans écriture ;
- le reste vient du contrôle « rejeu tardif » de `bookings` (références à des vols déjà modifiés
  depuis la réservation) — un avertissement, jamais un blocage, car `bookings` est insensible à
  l'ordre de rejeu (voir `DOCUMENTATION.md` § 6).

**Repartir de zéro** (test de reproductibilité complète) :
```bash
rm -rf bronze warehouse.duckdb      # PowerShell : Remove-Item -Recurse -Force bronze, warehouse.duckdb
python ingestion/run_month.py
```
Re-télécharge les 155 fichiers et reconstruit l'entrepôt depuis un état vide.

## Problèmes fréquents

- **`ModuleNotFoundError: No module named 'duckdb'` (ou `pandas`)** : le venv n'est pas activé —
  refaire l'étape 2.
- **Pas d'accès réseau** : `RuntimeError: Échec du téléchargement de https://raw.githubusercontent.com/...`
  — vérifier la connexion et l'accès à ce domaine (pas de proxy qui le bloque).
- **Mauvais dossier de lancement** : toujours lancer `python ingestion/run_month.py` depuis la
  racine du repo (celle qui contient `requirements.txt` et `sql/`), pas depuis `ingestion/`.
- **DuckDB trop ancien** (`< 1.4.4`) : erreurs sur le `CAST` des heures de vol ou la lecture des
  colonnes pandas ≥ 3 — réinstaller via `pip install -r requirements.txt` (voir
  `DOCUMENTATION.md` § 10 pour le détail des versions testées).
