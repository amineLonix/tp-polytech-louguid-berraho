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

### Lecture du bronze : jamais de téléchargement en silver

`common.py` expose deux fonctions de lecture distinctes :
- `fetch_csv(subdir, filename)` : télécharge si absent, puis relit — réservée aux `ingest_bronze`.
- `read_bronze_csv(subdir, filename)` : relit un fichier **déjà présent**, lève `FileNotFoundError`
  sinon — utilisée par tous les `ingest_silver`. Cette séparation évite qu'un `ingest_silver` lancé
  seul (sans `ingest_bronze` préalable) ne déclenche un téléchargement silencieux : la couche
  silver ne doit dépendre que de ce que bronze a déjà persisté sur disque.

### Validation de schéma

`common.validate_columns(df, expected_cols, entity_name)` compare les colonnes du snapshot à une
liste explicite (`AIRPORT_SNAPSHOT_COLS`, `FLIGHT_SNAPSHOT_COLS`, ...) et lève `ValueError` au
moindre écart (colonne manquante ou en trop) — appelée en tout premier dans chaque `ingest_silver`,
avant toute connexion à l'entrepôt : un échec de schéma ne crée ni ne modifie rien.

### `airports` et `flights` : snapshots complets → upsert + désactivation

Les deux tables suivent le même schéma de colonnes techniques (`is_active`, `deleted_date`,
`insert_timestamp`, `update_timestamp`) et le même algorithme, appliqué à l'état **courant** du
silver (pas au fichier de la veille, cf. § 6) :
- clé absente de la table → `INSERT` (`insert_timestamp = update_timestamp = now()`) ;
- clé déjà connue → `INSERT ... ON CONFLICT DO UPDATE`, qui ne retouche la ligne que si une
  colonne métier diffère (`IS DISTINCT FROM`) ou si la ligne était inactive (réactivation) — voir
  détail de cette clause au § 6 ;
- clé active non présente dans le snapshot du jour → désactivée (`is_active = false`,
  `deleted_date = <date du snapshot>`), jamais supprimée physiquement.

`silver_flights` ajoute une étape propre aux `flights` : `flight_date`, `departure_time` et
`arrival_time` arrivent en texte depuis le CSV (`VARCHAR`) et sont convertis avec
`CAST(... AS DATE)` / `CAST(... AS TIME)` au moment de l'`INSERT`. Le choix de `CAST` plutôt que
`TRY_CAST` est délibéré : `CAST` **échoue** sur une valeur non convertible, `TRY_CAST` renverrait
`NULL` en silence — on veut détecter une dérive de format, pas la masquer (cf. § 7).

### Transaction

Chaque `ingest_silver` (upsert + désactivation) s'exécute dans une transaction explicite
(`BEGIN TRANSACTION` / `COMMIT`, `ROLLBACK` sur toute exception) : un jour se charge entièrement ou
pas du tout, jamais d'état à moitié chargé si une étape échoue en cours de route.

### `passengers` et `bookings`

À compléter à l'étape suivante (silver passengers puis bookings).

## 5. Gold : modèle en étoile, grain, colonnes calculées, agrégation

À compléter.

## 6. Gestion des mises à jour, des suppressions et de l'idempotence

### Option (b) : `update_timestamp` ne bouge que si quelque chose a réellement changé

Le `DO UPDATE` de l'upsert est gardé par une clause `WHERE` :

```sql
ON CONFLICT (id) DO UPDATE SET <colonnes métier> = excluded.<colonnes métier>,
    is_active = true, deleted_date = NULL, update_timestamp = now()
WHERE table.col_1 IS DISTINCT FROM excluded.col_1 OR ... OR table.is_active = false
```

`IS DISTINCT FROM` (plutôt que `<>`) gère correctement les `NULL` des deux côtés. Le `OR
table.is_active = false` couvre la réactivation : une ligne qui réapparaît doit être retouchée même
si tous ses champs sont identiques à avant sa désactivation. Conséquence : **rejouer un jour sans
aucun changement réel laisse la ligne strictement identique, `update_timestamp` compris** — à la
différence du pattern initialement fourni dans `ingest_airports.py`, qui rafraîchissait
`update_timestamp` à chaque passage. DuckDB 2.0.1 accepte nativement un `WHERE` sur `DO UPDATE`
(vérifié par test direct), donc aucune réécriture alternative n'a été nécessaire.

Symétriquement, la désactivation ne cible que les lignes **encore actives**
(`WHERE is_active = true AND ... NOT IN snapshot`) : une ligne déjà inactive n'est jamais retouchée
par un second jour qui ne la contient toujours pas.

### Suppression = désactivation, jamais de `DELETE`

Une clé absente du snapshot du jour passe `is_active` à `false` et fige `deleted_date` à la date
**logique** du snapshot traité (le `day` reçu en paramètre, ou `2025-08-31` pour `init` — jamais
`today()`). La ligne reste en base pour préserver l'intégrité référentielle avec les réservations
qui la référencent déjà. Une clé qui réapparaît plus tard repasse `is_active = true` et
`deleted_date = NULL` via le chemin de réactivation ci-dessus.

### Idempotence : ce qui est garanti, et la limite du modèle « snapshot vs état courant »

La stratégie compare le snapshot du jour à l'état **courant** du silver plutôt qu'au fichier de la
veille — plus robuste à un replay isolé, mais avec une conséquence testée explicitement :

- **Rejouer le dernier jour traité, seul** : état strictement identique (empreinte complète,
  `update_timestamp` compris) — vérifié par hachage de l'intégralité des deux tables avant/après.
- **Rejouer toute la séquence (`init` + 30 jours) dans l'ordre, sur un entrepôt déjà au 30/09** :
  l'état **métier** final est identique (mêmes lignes actives/inactives, mêmes `deleted_date`,
  mêmes colonnes métier, `insert_timestamp` préservé — vérifié par hachage en excluant
  `update_timestamp`) et les comptages finaux restent corrects (81/0 aéroports, 714/18 vols).
  En revanche, `update_timestamp` n'est **pas** préservé à l'identique pour les clés apparues après
  `init` (par exemple les vols ajoutés en cours de mois) : rejouer `init` alors que l'entrepôt est
  déjà au 30/09 désactive transitoirement ces clés (absentes du snapshot `init`), qui sont ensuite
  réactivées au fil du replay des jours où elles apparaissent réellement — chaque aller-retour
  désactivation/réactivation touche `update_timestamp`, même si la valeur métier finale est
  correcte. Ce n'est pas un bug : c'est la conséquence directe de comparer « snapshot du jour » à
  « état courant » plutôt qu'à « snapshot du jour précédent ». Limite documentée, pas corrigée.
- **Rejouer un jour ANCIEN après des jours plus récents** (ex. le 05/09 après avoir atteint le
  30/09) : **corruption réelle et non auto-réparée**. Testé sur une copie du warehouse : rejouer
  uniquement le 05/09 après le 30/09 fait passer les vols inactifs de 18 à 292, parce que le
  snapshot du 05/09 ne contient pas les ~274 vols ajoutés entre le 6 et le 30 septembre — ils sont
  donc vus comme « absents du snapshot » et désactivés à tort, avec `deleted_date = 2025-09-05`.
  Contrairement au cas précédent, rien ne vient réparer cet état si le replay s'arrête là.

  **Règle de backfill qui en découle** : ne jamais rejouer un jour isolé qui n'est pas le plus
  récent déjà traité. Pour corriger ou rejouer une date passée, il faut rejouer **ce jour et tous
  les jours suivants jusqu'au jour le plus récent déjà atteint**, dans l'ordre chronologique —
  jamais un jour isolé au milieu d'une séquence déjà avancée.

### Horodatage

`insert_timestamp`/`update_timestamp` = heure réelle d'exécution (`now()`, stable pour l'ensemble
d'une requête SQL DuckDB — vérifié). `deleted_date` = date logique du snapshot traité, jamais
`now()`/`today()` : condition de l'idempotence et du backfill.

## 7. Qualité des données et contrôles

### Contrôles en place (airports, flights)

- **Dérive de schéma** : `validate_columns` compare les colonnes du snapshot à une liste explicite
  avant toute écriture — colonne manquante ou en trop ⇒ `ValueError`, rien n'est chargé (vérifié :
  un CSV `airports` auquel il manque `country` lève l'exception et ne crée même pas le fichier
  `warehouse.duckdb` s'il n'existait pas encore).
- **Conversions de type qui échouent bruyamment** : `flight_date`/`departure_time`/`arrival_time`
  sont converties avec `CAST` (pas `TRY_CAST`) — une valeur non convertible fait échouer tout le
  chargement du jour plutôt que de produire un `NULL` silencieux.
- **Unicité des clés** : `airport_id`/`flight_id` sont `PRIMARY KEY` sur les tables silver — un
  doublon dans un même snapshot (jamais rencontré sur ce jeu de données) ferait échouer l'`INSERT`.
- **Atomicité** : upsert + désactivation d'un jour dans une transaction explicite
  (`BEGIN`/`COMMIT`/`ROLLBACK`) — pas d'état partiel si une étape échoue.
- **Recette chiffrée au 30/09**, vérifiée par exécution complète (`init` + 30 jours) :
  `airports` 81 lignes, 0 inactive, 1 modification ; `flights` 714 lignes, 18 inactives (696
  actives). Les `deleted_date` des vols inactifs ont été recalculés indépendamment par diff
  jour-à-jour des CSV bronze (sans repasser par le pipeline) : 0 divergence avec les 18 lignes
  produites par `ingest_silver`. Même recoupement pour les modifications : 21 `flight_id`
  distincts avec au moins un champ métier modifié sur le mois (diff CSV), contre 39 lignes où
  `update_timestamp > insert_timestamp` côté pipeline — écart entièrement expliqué par les 18
  désactivations, qui déclenchent elles aussi une mise à jour de `update_timestamp`
  (21 modifications métier + 18 désactivations = 39).
- **Idempotence et ordre de rejeu** : voir § 6 (empreinte avant/après replay, cas de réactivation
  synthétique, cas de rejeu désordonné).

### Non couvert à ce stade (hors scope de l'étape silver airports/flights)

- Contrôle de volume (fichier vide ou anormalement petit) : pas encore de seuil explicite — à
  envisager si le pipeline doit un jour détecter un export source tronqué.
- Intégrité référentielle des réservations vers vols/passagers/aéroports : nécessite `bookings` et
  `passengers`, traitée à l'étape silver correspondante.
- Un échec **au milieu** de la transaction (après son ouverture) n'a pas été provoqué
  artificiellement dans les tests : la validation de schéma, qui est la principale cause d'échec
  attendue, se produit avant toute écriture. L'atomicité de la transaction elle-même repose sur les
  garanties ACID standard de DuckDB plutôt que sur un test dédié.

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
