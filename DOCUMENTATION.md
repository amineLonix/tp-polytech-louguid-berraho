# Documentation — Pipeline médaillon compagnie aérienne

## 1. Vue d'ensemble et architecture médaillon

À compléter.

## 2. Sources et observations

Jeu de données synthétique (seed fixe) simulant un mois (septembre 2025) de données d'une
compagnie aérienne, livré sous forme de 155 fichiers CSV :
- `init/` : état au 2025-08-31 (noms sans date) — `airports.csv`, `flights.csv`,
  `passengers_en.csv`, `passengers_fr.csv`, `bookings.csv`.
- `2025-09/` : un export par jour et par entité du 2025-09-01 au 2025-09-30
  (`<entite>_YYYY-MM-DD.csv`).

Le pipeline télécharge ces fichiers depuis
`https://raw.githubusercontent.com/kevinl75/tp-polytech-dataset/main/...` ; la copie locale
`../dataset/` n'a servi qu'à l'exploration ci-dessous et n'est jamais lue par le pipeline.

### Schéma réel par fichier

| Fichier | Colonnes | Clé | Nulls |
|---|---|---|---|
| `airports` | `airport_id, iata_code, airport_name, city, country` | `airport_id` | 0 |
| `flights` | `flight_id, flight_number, airline, origin_airport_id, destination_airport_id, flight_date, departure_time, arrival_time, aircraft_type` | `flight_id` | 0 |
| `passengers_en` | `passenger_id, first_name, last_name, gender, nationality, email, birth_date, signup_date` | `passenger_id` | 0 |
| `passengers_fr` | `id_passager, prenom, nom, genre, nationalite, email, date_naissance, date_inscription` | `id_passager` | 0 |
| `bookings` | `booking_id, passenger_id, flight_id, airport_id, seat_class, amount, currency, booking_date, booking_channel` | `booking_id` | 0 |

Formats observés : `flights.departure_time`/`arrival_time` en `HH:MM` sans fuseau horaire ;
`passengers_en` en dates `YYYY-MM-DD` et genre `Male`/`Female` ; `passengers_fr` en dates
`DD/MM/YYYY` et genre `Homme`/`Femme`. `passengers_fr.csv` est un fichier UTF-8 valide (un
affichage mojibake constaté dans un terminal Windows a été vérifié et écarté : ce n'est pas un
problème d'encodage réel). Aucune cellule vide, aucune ligne dupliquée, aucune dérive de schéma
sur les 30 jours, détectés sur l'ensemble des fichiers.

### Snapshot complet ou delta ?

`airports`, `flights`, `passengers_en`, `passengers_fr` sont des **snapshots complets** (le
fichier du jour contient tout l'historique connu, pas seulement les nouveautés) ; `bookings` est
un **delta du jour** (chaque fichier journalier ne contient que les réservations faites ce
jour-là — vérifié : `booking_date` n'a qu'une seule valeur distincte dans chaque fichier
`bookings_<date>.csv`).

### Volumétrie et évolution sur septembre

| Entité | Lignes `init` | Ajouts (mois) | Disparitions | Modifications | Colonnes modifiées | Réapparitions |
|---|---|---|---|---|---|---|
| `airports` | 80 | +1 | 0 | 1 | `airport_name` | aucune |
| `flights` | 420 | +294 | -18 | 21 | `departure_time`, `arrival_time`, `aircraft_type`, `flight_date` | aucune |
| `passengers_en` | 900 | +224 | -5 | 6 | `email` (6/6) | aucune |
| `passengers_fr` | 900 | +197 | -2 | 5 | `nom` (×2), `nationalite` (×3) | aucune |
| `bookings` | 480 (août) | 38 450 sur septembre | — (immuable) | — (immuable) | — | — |

État final au 30/09/2025 : `airports` 81 lignes (0 inactive) ; `flights` 714 lignes dont 18
inactives (696 actives) ; `passengers_en` 1 124 lignes dont 5 inactives ; `passengers_fr` 1 097
lignes dont 2 inactives ; `bookings` 38 930 lignes cumulées (0 doublon de `booking_id` sur
l'ensemble `init` + septembre).

Sur `flights`, 27,2 % des vols (189/696 au 30/09) ont `arrival_time < departure_time` : un
passage de minuit, pas une anomalie — trop fréquent pour être un cas limite.

### `passengers_en` vs `passengers_fr`

Deux schémas pour deux systèmes sources (CRM anglophone / francophone) sur la même population :
colonnes renommées (`passenger_id`/`id_passager`, `first_name`/`prenom`, `last_name`/`nom`,
`nationality`/`nationalite`), genre en valeurs différentes (`Male`/`Female` vs `Homme`/`Femme`),
dates dans des formats différents (`YYYY-MM-DD` vs `DD/MM/YYYY`). La colonne `email` existe et
est nommée identiquement dans les deux sources. Les `passenger_id`/`id_passager` proviennent
d'une séquence globale sans chevauchement (`P00001`-`P00900` en EN, `P00901`-`P01800` en FR sur
`init/`, vérifié à 0 id en commun) : la consolidation porte sur le schéma, pas sur la
déduplication d'identifiants.

### Intégrité des `bookings`

Vérifié sur l'intégralité `init` + 30 jours (39 contrôles journaliers, contre les fichiers **du
même jour**) : 0 `flight_id` invalide, 0 `passenger_id` invalide, 0 `airport_id` invalide, 0 cas
où `airport_id ≠ origin_airport_id` du vol réservé, 0 cas où `booking_date > flight_date`. Trois
devises observées (`EUR`, `USD`, `GBP`), aucune autre ; `amount` toujours strictement positif
(72,0 à 3 078,9), jamais nul.

## 3. Bronze

La couche bronze stocke les fichiers CSV sources **tels que téléchargés**, sans aucune
transformation, dans `bronze/<subdir>/<filename>` (`bronze/init/...` et `bronze/2025-09/...`,
qui reflètent l'arborescence du dataset source).

- `common.fetch_csv(subdir, filename)` télécharge `{RAW_BASE}/{subdir}/{filename}` **seulement
  si le fichier n'est pas déjà présent en local**, écrit d'abord dans un fichier temporaire
  (`<filename>.tmp`) puis le renomme de façon atomique (`os.replace`) vers sa destination
  finale — un téléchargement interrompu ne laisse donc jamais de fichier partiel en bronze.
  Échoue explicitement (exception) si le téléchargement échoue (erreur HTTP) ou si le contenu
  reçu est vide. Relit toujours le fichier final depuis le disque pour retourner un
  `DataFrame` — jamais le contenu téléchargé en mémoire directement.
- Chaque `ingest_bronze(day, init)` des 4 entités résout le chemin source via un helper
  `_snapshot_file`/`_snapshot_files` (même pattern que celui fourni dans `ingest_airports.py`) et
  appelle `fetch_csv` — pour `passengers`, les deux fichiers `passengers_en`/`passengers_fr` du
  jour.
- Idempotence : rejouer `ingest_bronze` pour un jour déjà présent ne déclenche aucun nouveau
  téléchargement (vérifié par les dates de modification des fichiers et par interception des
  appels réseau). Supprimer un seul fichier de `bronze/` puis rejouer ne retélécharge que ce
  fichier.

## 4. Silver, avec la stratégie de chargement par entité

À compléter.

## 5. Gold : modèle en étoile, grain, colonnes calculées, agrégation

À compléter.

## 6. Gestion des mises à jour, des suppressions et de l'idempotence

À compléter.

## 7. Qualité des données et contrôles

À compléter.

## 8. Diagramme du modèle (Mermaid erDiagram)

À compléter.

## 9. Limites connues

À compléter.

## 10. Exécution : comment lancer le projet

```bash
cd "tp-polytech-louguid-berraho"
python3 -m venv venv
source venv/Scripts/activate        # .\venv\Scripts\activate sous Windows PowerShell
pip install -r requirements.txt

# Rejoue tout septembre (init + 30 jours), couche par couche :
python ingestion/run_month.py
```

Pour repartir de zéro et vérifier la reproductibilité complète (régénère bronze et l'entrepôt
depuis un clone propre) :

```bash
rm -rf bronze warehouse.duckdb
python ingestion/run_month.py
```

Pour explorer l'entrepôt généré :

```bash
python -c "import duckdb; print(duckdb.connect('warehouse.duckdb').sql('SHOW ALL TABLES'))"
```

`bronze/` et `warehouse.duckdb` ne sont jamais committés (voir `.gitignore`) : tout se régénère
en relançant `run_month.py` depuis un clone propre du repo.
