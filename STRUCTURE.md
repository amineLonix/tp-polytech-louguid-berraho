# STRUCTURE.md — Carte du projet

Vue d'ensemble du repo : à quoi sert chaque dossier et chaque fichier, en lien avec le barème du TP.

## Arborescence

```
tp-polytech-louguid-berraho/
├── README.md                   # énoncé officiel du TP, fait foi en cas de doute
├── DOCUMENTATION.md             # choix de modélisation, diagrammes, limites connues (livrable)
├── STRUCTURE.md                 # ce fichier
├── GUIDE_LANCEMENT.md           # guide pas à pas pour lancer et vérifier le pipeline
├── requirements.txt              # dépendances Python : pandas, duckdb (rien d'autre pour le cœur du TP)
├── .gitignore                    # exclut tout ce qui est généré ou local (voir plus bas)
├── ingestion/
│   ├── common.py                 # utilitaires partagés : téléchargement bronze, watermark, contrôles qualité
│   ├── ingest_airports.py        # entité aéroports — bronze / silver / gold
│   ├── ingest_flights.py         # entité vols — bronze / silver / gold
│   ├── ingest_passengers.py      # entité passagers (unification EN+FR) — bronze / silver / gold
│   ├── ingest_bookings.py        # entité réservations — bronze / silver / gold, + fait et agrégat
│   └── run_month.py              # orchestration : rejoue init + les 30 jours de septembre 2025
├── sql/
│   ├── init/dim_currency.sql     # table de référence des taux de change
│   └── analysis/queries_analyse.sql  # requêtes d'analyse pour valider le modèle gold (non rendues)
│
├── bronze/                       # [généré, non versionné] CSV bruts téléchargés
├── warehouse.duckdb              # [généré, non versionné] entrepôt DuckDB (silver + gold)
└── venv/                         # [généré, non versionné] environnement virtuel Python
```

## Fichiers et dossiers

| Fichier / dossier | Rôle | Origine | Critère du barème |
|---|---|---|---|
| `README.md` | Énoncé officiel du TP | Fourni | support / non noté |
| `DOCUMENTATION.md` | Justification des choix de modélisation et de chargement, diagrammes, limites connues | Écrit par nous | Documentation 5 pts |
| `STRUCTURE.md` | Carte du projet | Écrit par nous | support / non noté |
| `GUIDE_LANCEMENT.md` | Guide de lancement et de vérification | Écrit par nous | support / non noté |
| `requirements.txt` | Dépendances Python | Fourni, une borne modifiée par nous (voir plus bas) | support / non noté |
| `.gitignore` | Exclusions git | Fourni | support / non noté |
| `ingestion/common.py` | Fonctions partagées par les 4 scripts (téléchargement, lecture bronze, validation de schéma, watermark, garde-fou de volume) | `get_connection` fourni, reste écrit par nous | Bronze 5 pts / Silver 5 pts |
| `ingestion/ingest_airports.py` | Ingestion de l'entité aéroports, modèle de référence pour les 3 autres | `ingest_silver`/`ingest_gold` fournis (silver modifié par nous, voir plus bas), `ingest_bronze` écrit par nous | Bronze 5 pts / Silver 5 pts / Gold 5 pts |
| `ingestion/ingest_flights.py` | Ingestion de l'entité vols | Écrit par nous | Bronze 5 pts / Silver 5 pts / Gold 5 pts |
| `ingestion/ingest_passengers.py` | Ingestion de l'entité passagers | Écrit par nous | Bronze 5 pts / Silver 5 pts / Gold 5 pts |
| `ingestion/ingest_bookings.py` | Ingestion de l'entité réservations, construction du fait et de l'agrégat | Écrit par nous | Bronze 5 pts / Silver 5 pts / Gold 5 pts |
| `ingestion/run_month.py` | Orchestre le rejeu de septembre 2025 couche par couche | Fourni, non modifié | support / non noté |
| `sql/init/dim_currency.sql` | Taux de change de référence | Fourni, non modifié | support / non noté |
| `sql/analysis/queries_analyse.sql` | Idées de requêtes d'analyse | Fourni (énoncés), non rendu | support / non noté |
| `bronze/` | CSV bruts, tels que téléchargés | Généré par `ingest_bronze` | Bronze 5 pts (contenu) |
| `warehouse.duckdb` | Entrepôt DuckDB (silver + gold + tables techniques) | Généré par le pipeline | Silver 5 pts / Gold 5 pts (contenu) |
| `venv/` | Environnement virtuel Python | Généré par `python -m venv` | support / non noté |

### Les 4 scripts `ingest_*.py`, fonction par fonction

| Script | Fonction | Produit | Critère |
|---|---|---|---|
| `ingest_airports.py` | `ingest_bronze(day, init)` | `bronze/init/airports.csv` ou `bronze/2025-09/airports_<date>.csv` | Bronze 5 pts |
| | `ingest_silver(day, init)` | Table `silver_airports` (upsert + désactivation) | Silver 5 pts |
| | `ingest_gold()` | Table `dim_airport` | Gold 5 pts |
| `ingest_flights.py` | `ingest_bronze(day, init)` | `bronze/.../flights*.csv` | Bronze 5 pts |
| | `ingest_silver(day, init)` | Table `silver_flights` (upsert + désactivation) | Silver 5 pts |
| | `ingest_gold()` | Table `dim_flight` (+ `duration_minutes`, `is_overnight`) | Gold 5 pts |
| `ingest_passengers.py` | `ingest_bronze(day, init)` | `bronze/.../passengers_en*.csv` et `passengers_fr*.csv` | Bronze 5 pts |
| | `ingest_silver(day, init)` | Table `silver_passengers` (unification EN+FR, upsert + désactivation) | Silver 5 pts |
| | `ingest_gold()` | Table `dim_passenger` (+ `age`, `age_bracket`, `age_reference_date`) | Gold 5 pts |
| `ingest_bookings.py` | `ingest_bronze(day, init)` | `bronze/.../bookings*.csv` | Bronze 5 pts |
| | `ingest_silver(day, init)` | Table `silver_bookings` (insert idempotent) | Silver 5 pts |
| | `ingest_gold()` | Tables `dim_date`, `fact_booking` (+ `amount_eur`, `passenger_age_at_flight`), `agg_revenue_daily_airline` | Gold 5 pts |

## Tables de `warehouse.duckdb`, par couche

| Couche | Table | Rôle |
|---|---|---|
| Silver | `silver_airports` | État courant des aéroports (SCD1 + désactivation logique) |
| Silver | `silver_flights` | État courant des vols (SCD1 + désactivation logique) |
| Silver | `silver_passengers` | État courant des passagers, EN+FR unifiés (SCD1 + désactivation logique) |
| Silver | `silver_bookings` | Réservations, insert idempotent, immuables |
| Gold | `dim_airport` | Dimension aéroport (référencée deux fois par le fait : départ et arrivée) |
| Gold | `dim_flight` | Dimension vol, enrichie de la durée de vol |
| Gold | `dim_passenger` | Dimension passager, enrichie de la tranche d'âge (sans `email`) |
| Gold | `dim_date` | Dimension calendaire générée |
| Gold | `dim_currency` | Taux de change de référence (table fournie, pas produite par le pipeline) |
| Gold | `fact_booking` | Fait, grain = une réservation, enrichi de `amount_eur` et `passenger_age_at_flight` |
| Gold | `agg_revenue_daily_airline` | Agrégat : chiffre d'affaires par jour de vente et par compagnie |
| Technique | `pipeline_watermark` | Dernier snapshot appliqué par entité (`airports`/`flights`/`passengers`), garantit l'idempotence face à un rejeu désordonné |

## Éléments non versionnés

`bronze/`, `warehouse.duckdb` et `venv/` sont exclus par `.gitignore` : ce sont des artefacts **générés**, entièrement reconstructibles en relançant `ingestion/run_month.py` depuis un clone propre (voir `GUIDE_LANCEMENT.md`). Les committer gonflerait le repo pour rien et créerait un risque de divergence entre le code et des données figées.

## Modifications apportées à des fichiers fournis

| Fichier | Modification | Raison (en une ligne) |
|---|---|---|
| `ingestion/ingest_airports.py` (`ingest_silver`) | `update_timestamp` ne bouge plus que si une valeur a réellement changé (option b) | Rejouer un jour sans changement laisse la ligne strictement identique — voir `DOCUMENTATION.md` § 6 |
| `requirements.txt` | Borne relevée à `duckdb>=1.4.4` (depuis `duckdb>=0.10`) | Versions antérieures incompatibles avec le code tel qu'écrit (`CAST` vers `TIME`, lecture pandas ≥ 3) — voir `DOCUMENTATION.md` § 10 |

Aucun autre fichier fourni n'a été modifié.
