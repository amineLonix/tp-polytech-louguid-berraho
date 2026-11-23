# Documentation — Pipeline médaillon compagnie aérienne

## Synthèse des choix

**Fait et dimensions.** Le fait est `fact_booking`, au grain **une ligne = une réservation** (le
plus fin possible dans ce jeu de données) : une réservation est datée, mesurable (`amount`,
`amount_eur`) et immuable une fois émise (vérifié : 0 correction a posteriori sur 38 930
réservations, § 2) — exactement la définition cours d'un fait (« ce qui se passe »). `airport`,
`flight`, `passenger`, `date` et `currency` sont des dimensions : elles décrivent un contexte qui
évolue lentement (1 aéroport modifié, 21 vols modifiés, 11 passagers modifiés sur tout septembre,
§ 2) plutôt qu'un événement daté. `airport` et `date` jouent chacun un **double rôle** (aéroport
de départ/d'arrivée, date de réservation/de vol) : une seule dimension référencée deux fois par le
fait, plutôt que deux copies.

**Mises à jour et suppressions.** `airports`/`flights`/`passengers` sont des snapshots complets :
chaque jour est comparé à l'état **courant** du silver et chargé par **upsert conditionnel**
(SCD Type 1 — écrasement, pas d'historique), protégé par un **watermark** par entité qui empêche
un snapshot périmé de désactiver à tort des clés apparues depuis, en cas de rejeu désordonné. Une
clé absente du jour est **désactivée** (`is_active = false`), jamais supprimée physiquement, pour
préserver l'intégrité référentielle avec les réservations qui la référencent déjà ; une clé qui
réapparaît est réactivée. `bookings` est un delta immuable : **insert idempotent**
(`ON CONFLICT DO NOTHING`), sans watermark ni désactivation — inutiles par construction du
dataset (§ 6).

**Limites connues** (détail § 9) : (1) le watermark interdit toute correction d'un jour déjà
dépassé — corriger un jour ancien exige de supprimer l'entrepôt et de rejouer depuis `bronze/` ;
(2) `duration_minutes` suppose l'absence de changement de fuseau horaire, non vérifiable avec les
seules heures locales fournies par la source ; (3) les dimensions sont en SCD1 : `fact_booking`
reflète toujours la version **actuelle** d'un vol ou d'un passager, jamais celle en vigueur au
moment de la réservation ; (4) `age`/`age_bracket` sont calculés par rapport au dernier snapshot
`passengers` traité (watermark), pas à la date du jour — déterministe, mais potentiellement en
retard en cas d'échec d'ingestion prolongé sur cette seule entité.

**Diagramme** : schéma en étoile complet (fait, dimensions, clés primaires/étrangères, colonnes
calculées) en § 8.

## Sommaire

1. [Vue d'ensemble et architecture médaillon](#1-vue-densemble-et-architecture-médaillon)
2. [Sources et observations](#2-sources-et-observations)
3. [Bronze](#3-bronze)
4. [Silver, stratégie de chargement par entité](#4-silver-stratégie-de-chargement-par-entité)
5. [Gold, modèle en étoile et colonnes calculées](#5-gold-modèle-en-étoile-et-colonnes-calculées)
6. [Gestion des mises à jour, des suppressions et de l'idempotence](#6-gestion-des-mises-à-jour-des-suppressions-et-de-lidempotence)
7. [Qualité des données et contrôles](#7-qualité-des-données-et-contrôles)
8. [Diagrammes du modèle](#8-diagrammes-du-modèle)
9. [Limites connues](#9-limites-connues)
10. [Exécution](#10-exécution)

## 1. Vue d'ensemble et architecture médaillon

Le pipeline ingère chaque jour les exports CSV d'une compagnie aérienne fictive (aéroports, vols,
passagers EN/FR, réservations) et les modélise en étoile pour les équipes business, dans un
entrepôt DuckDB unique (`warehouse.duckdb`). L'architecture suit le pattern **médaillon**, trois
couches qui matérialisent chacune un niveau de confiance croissant sur les données :

| Couche | Contenu | Principe directeur |
|---|---|---|
| **Bronze** | CSV sources tels que téléchargés, stockés sur disque (`bronze/`) | **Ne jamais altérer le brut** : aucun filtre, aucune transformation. Permet de rejouer tout l'historique depuis zéro, bronze faisant office de source de vérité locale face à une source distante qui ne garde pas d'historique accessible. |
| **Silver** | Une table par entité, schéma unique, nettoyé (ex. passagers EN+FR unifiés) | **Schema drift détecté et bloquant**, stratégie de chargement adaptée à la nature de chaque source (snapshot complet vs delta), idempotence paramétrée par une date explicite. |
| **Gold** | Schéma en étoile (fait + dimensions) et une table d'agrégation | **Grain le plus fin possible** pour le fait, colonnes calculées pour l'usage métier, reconstruction complète et déterministe depuis l'état courant du silver. |

Chaque entité (`airports`, `flights`, `passengers`, `bookings`) est portée par un script dédié
dans `ingestion/`, exposant trois fonctions `ingest_bronze`, `ingest_silver`, `ingest_gold`.
Chaque fonction ne lit que ce que la précédente a **persisté sur disque** (le fichier bronze, puis
la table silver) — jamais un objet Python passé directement d'une étape à l'autre. Cette
séparation stricte par le stockage, plutôt que par la mémoire, est ce qui rend chaque étape
rejouable et testable indépendamment des autres (c'est le même principe qu'un orchestrateur par
assets matérialisés, cf. bonus Dagster évoqué dans le code fourni).

`ingest_bronze` et `ingest_silver` sont **paramétrées par une date** et idempotentes : rejouer un
jour ne duplique rien et laisse l'état final inchangé (jamais `now()`/`today()` dans la logique
métier — condition du backfill, § 6). `ingest_gold` ne prend pas de date : elle reconstruit
chaque table entièrement depuis l'état **courant** du silver, à chaque passage.

## 2. Sources et observations

Jeu de données synthétique (seed fixe) simulant un mois (septembre 2025) de données d'une
compagnie aérienne, livré sous forme de 155 fichiers CSV :
- `init/` : état au 2025-08-31 (noms sans date) — `airports.csv`, `flights.csv`,
  `passengers_en.csv`, `passengers_fr.csv`, `bookings.csv`.
- `2025-09/` : un export par jour et par entité du 2025-09-01 au 2025-09-30
  (`<entite>_YYYY-MM-DD.csv`).

Le pipeline télécharge ces fichiers depuis
`https://raw.githubusercontent.com/kevinl75/tp-polytech-dataset/main/...` ; la copie locale
`../dataset/` n'a servi qu'à cette phase d'exploration et n'est jamais lue par le pipeline.

### Schéma réel par fichier

| Fichier | Colonnes | Clé |
|---|---|---|
| `airports` | `airport_id, iata_code, airport_name, city, country` | `airport_id` |
| `flights` | `flight_id, flight_number, airline, origin_airport_id, destination_airport_id, flight_date, departure_time, arrival_time, aircraft_type` | `flight_id` |
| `passengers_en` | `passenger_id, first_name, last_name, gender, nationality, email, birth_date, signup_date` | `passenger_id` |
| `passengers_fr` | `id_passager, prenom, nom, genre, nationalite, email, date_naissance, date_inscription` | `id_passager` |
| `bookings` | `booking_id, passenger_id, flight_id, airport_id, seat_class, amount, currency, booking_date, booking_channel` | `booking_id` |

Formats observés : `flights.departure_time`/`arrival_time` en `HH:MM` sans fuseau horaire ;
`passengers_en` en dates `YYYY-MM-DD` et genre `Male`/`Female` ; `passengers_fr` en dates
`DD/MM/YYYY` et genre `Homme`/`Femme`. `passengers_fr.csv` est un fichier UTF-8 valide (un
affichage mojibake constaté dans un terminal Windows a été vérifié et écarté : ce n'est pas un
problème d'encodage réel). Aucune cellule vide, aucune ligne dupliquée, aucune dérive de schéma
sur les 30 jours, détectées sur l'ensemble des fichiers.

### Snapshot complet ou delta ?

`airports`, `flights`, `passengers_en`, `passengers_fr` sont des **snapshots complets** (le
fichier du jour contient tout l'historique connu, pas seulement les nouveautés) ; `bookings` est
un **delta du jour** (chaque fichier journalier ne contient que les réservations faites ce
jour-là — vérifié : `booking_date` n'a qu'une seule valeur distincte dans chaque fichier
`bookings_<date>.csv`). Cette distinction, tirée des données et non du README, conditionne tous
les choix de chargement du § 4.

### Volumétrie et évolution sur septembre

| Entité | Lignes `init` | Ajouts (mois) | Disparitions | Modifications | Colonnes modifiées |
|---|---|---|---|---|---|
| `airports` | 80 | +1 | 0 | 1 | `airport_name` |
| `flights` | 420 | +294 | −18 | 21 | `departure_time`, `arrival_time`, `aircraft_type`, `flight_date` |
| `passengers_en` | 900 | +224 | −5 | 6 | `email` (6/6) |
| `passengers_fr` | 900 | +197 | −2 | 5 | `nom` (×2), `nationalite` (×3) |
| `bookings` | 480 (août) | 38 450 sur septembre | — (immuable) | — (immuable) | — |

État final au 30/09/2025 : `airports` 81 lignes (0 inactive) ; `flights` 714 lignes dont 18
inactives (696 actives) ; `passengers_en` 1 124 lignes dont 5 inactives ; `passengers_fr` 1 097
lignes dont 2 inactives ; `bookings` 38 930 lignes cumulées (0 doublon de `booking_id` sur
l'ensemble `init` + septembre).

Sur `flights`, 27,2 % des vols actifs (189/696 au 30/09) ont `arrival_time < departure_time` : un
passage de minuit, pas une anomalie — trop fréquent pour être un cas limite (§ 5).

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
qui reflètent l'arborescence du dataset source). Principe du cours appliqué : ne jamais altérer le
brut, pour que l'historique complet reste rejouable sans dépendre de la disponibilité future de la
source distante.

- `common.fetch_csv(subdir, filename)` télécharge `{RAW_BASE}/{subdir}/{filename}` **seulement
  si le fichier n'est pas déjà présent en local**, écrit dans un fichier temporaire
  (`<filename>.tmp`) puis le renomme de façon atomique (`os.replace`) vers sa destination finale —
  un téléchargement interrompu ne laisse donc jamais de fichier partiel en bronze. Échoue
  explicitement (exception) si le téléchargement échoue (erreur HTTP) ou si le contenu reçu est
  vide. Relit toujours le fichier final depuis le disque pour retourner un `DataFrame` — jamais le
  contenu téléchargé en mémoire directement.
- Chaque `ingest_bronze(day, init)` des 4 entités résout le chemin source via un helper
  `_snapshot_file`/`_snapshot_files` (même pattern que `ingest_airports.py`) et appelle
  `fetch_csv` — pour `passengers`, les deux fichiers `passengers_en`/`passengers_fr` du jour.
- Idempotence : rejouer `ingest_bronze` pour un jour déjà présent ne déclenche aucun nouveau
  téléchargement (vérifié par les dates de modification des fichiers et par interception des
  appels réseau). Supprimer un seul fichier de `bronze/` puis rejouer ne retélécharge que ce
  fichier.

## 4. Silver, stratégie de chargement par entité

### Stratégie retenue, par entité

| Entité | Nature de la source | Stratégie | Pourquoi |
|---|---|---|---|
| `airports`, `flights`, `passengers` | snapshot complet | upsert conditionnel + désactivation logique | le fichier du jour contient tout l'état connu : comparer au silver courant permet de détecter apparitions, modifications et disparitions |
| `bookings` | delta immuable du jour | insert idempotent | chaque jour n'apporte que ses propres clés, jamais corrigées a posteriori par la source (§ 2) : rien à comparer, rien à désactiver |

### Lecture du bronze : jamais de téléchargement en silver

`common.py` expose deux fonctions de lecture distinctes :
- `fetch_csv(subdir, filename)` : télécharge si absent, puis relit — réservée aux `ingest_bronze`.
- `read_bronze_csv(subdir, filename)` : relit un fichier **déjà présent**, lève `FileNotFoundError`
  sinon — utilisée par tous les `ingest_silver`. Cette séparation évite qu'un `ingest_silver` lancé
  seul (sans `ingest_bronze` préalable) ne déclenche un téléchargement silencieux : la couche
  silver ne dépend que de ce que bronze a déjà persisté sur disque.

### Validation de schéma

`common.validate_columns(df, expected_cols, entity_name)` compare les colonnes du snapshot à une
liste explicite (`AIRPORT_COLS`, `FLIGHT_SNAPSHOT_COLS`, ...) et lève `ValueError` au moindre écart
(colonne manquante ou en trop) — appelée en tout premier dans chaque `ingest_silver`, avant toute
écriture. Principe du cours : **schema drift détecté explicitement, échec bruyant** plutôt qu'un
`SELECT *` qui chargerait un schéma partiel en silence.

### `airports` et `flights` : snapshots complets → upsert + désactivation

Les deux tables suivent le même schéma de colonnes techniques (`is_active`, `deleted_date`,
`insert_timestamp`, `update_timestamp`) et le même algorithme, appliqué à l'état **courant** du
silver (pas au fichier de la veille, cf. § 6 pour la raison de ce choix) :
- clé absente de la table → `INSERT` (`insert_timestamp = update_timestamp = now()`) ;
- clé déjà connue → `INSERT ... ON CONFLICT DO UPDATE`, qui ne retouche la ligne que si une
  colonne métier diffère (`IS DISTINCT FROM`) ou si la ligne était inactive (réactivation) —
  détail de cette clause au § 6 ;
- clé active non présente dans le snapshot du jour → désactivée (`is_active = false`,
  `deleted_date = <date du snapshot>`), jamais supprimée physiquement.

`silver_flights` ajoute une conversion propre aux `flights` : `flight_date`, `departure_time` et
`arrival_time` arrivent en texte depuis le CSV (`VARCHAR`) et sont converties avec
`CAST(... AS DATE)` / `CAST(... AS TIME)` au moment de l'`INSERT`. `CAST` est préféré à `TRY_CAST`
par principe : `CAST` **échoue** sur une valeur non convertible, `TRY_CAST` renverrait `NULL` en
silence — on veut détecter une dérive de format, pas la masquer (§ 7).

Chaque `ingest_silver` (upsert + désactivation) s'exécute dans une transaction explicite
(`BEGIN TRANSACTION` / `COMMIT`, `ROLLBACK` sur toute exception) : un jour se charge entièrement ou
pas du tout, jamais d'état à moitié chargé si une étape échoue en cours de route.

### `passengers` : unification EN/FR

Deux sources, deux schémas, une seule table `silver_passengers` (`passenger_id` `PRIMARY KEY`,
colonnes métier unifiées + `source_system` `'EN'`/`'FR'` pour la traçabilité, colonnes techniques
habituelles). Chaque source a sa **propre** validation de schéma (`PASSENGER_EN_COLS` /
`PASSENGER_FR_COLS`) avant toute unification.

| Transformation | Détail |
|---|---|
| Renommage | `id_passager→passenger_id`, `prenom→first_name`, `nom→last_name`, `genre→gender`, `nationalite→nationality`, `date_naissance→birth_date`, `date_inscription→signup_date` ; `email` déjà nommée pareil dans les deux sources |
| Genre | dictionnaire fermé : `Male`/`Homme → 'Male'`, `Female`/`Femme → 'Female'` ; toute autre valeur fait échouer le job (pas de `ELSE NULL`) |
| Dates | `pd.to_datetime(..., format=fmt, errors="raise")`, `fmt="%Y-%m-%d"` pour EN et `"%d/%m/%Y"` pour FR — un format non respecté fait échouer le job, pas de coercition silencieuse vers `NaT` |
| Collision d'identifiants | un `passenger_id` présent dans EN **et** FR le même jour fait échouer le job : signal de corruption, les deux séquences sont censées être disjointes (§ 2) |

Le snapshot de comparaison est l'union EN + FR du jour (`pd.concat`), puis exactement le même
algorithme upsert + désactivation (option (b), watermark, garde-fou de volume, transaction) que
`flights`, sur `passenger_id`.

### `bookings` : delta immuable → insert idempotent

Le fichier du jour de `bookings` n'est pas un snapshot complet mais un **delta** : chaque fichier
journalier ne contient que les réservations faites ce jour-là, et les réservations déjà vues ne
sont jamais corrigées a posteriori par la source (§ 2). `silver_bookings` (`booking_id`
`PRIMARY KEY`, colonnes du CSV + `amount` recasté en `DECIMAL(10,2)` — un montant n'est jamais
stocké en flottant — + `insert_timestamp`/`update_timestamp`, ce dernier figé à l'insertion : un
fait immuable n'a pas de notion de mise à jour) se charge par un simple
`INSERT ... ON CONFLICT (booking_id) DO NOTHING`, après une série de contrôles en lecture seule
(détail § 7) :
- un `booking_id` déjà présent avec un contenu **identique** est un simple rejeu : l'`INSERT` ne
  fait rien, aucun timestamp ne bouge ;
- un `booking_id` déjà présent avec un contenu **différent** viole le contrat d'immuabilité de la
  source : le job échoue bruyamment (`_check_immutable`), avant toute écriture.

## 5. Gold, modèle en étoile et colonnes calculées

### Principe de reconstruction

Chaque table gold est **reconstruite en entier** depuis l'état courant du silver
(`CREATE OR REPLACE TABLE ... AS SELECT ...`), sans date en paramètre — contrairement au silver,
le gold ne connaît que « l'état actuel », pas une notion de jour traité. `run_month.py` appelle les
quatre `ingest_gold()` dans l'ordre `airports, flights, passengers, bookings` (`ENTITIES`) à
chaque passage (`init` et chacun des 30 jours) : `dim_flight`, `dim_passenger` et `dim_airport`
sont donc toujours à jour quand `ingest_bookings.ingest_gold()` construit `fact_booking`, qui en
dépend.

Deux garanties transversales :
- **Timestamps techniques déterministes, jamais `now()` en gold.** Les dimensions et le fait
  héritent de `insert_timestamp`/`update_timestamp` du silver (première apparition / dernière
  modification de la ligne **silver** sous-jacente) ; l'agrégat prend `MIN(insert_timestamp)` /
  `MAX(update_timestamp)` de ses lignes `fact_booking` sources ; `dim_date`, qui n'a pas de source
  événementielle propre, prend les bornes `MIN(insert_timestamp)`/`MAX(update_timestamp)` de
  `silver_bookings` et `silver_flights` réunies — les deux tables qui déterminent l'étendue du
  calendrier. Conséquence directe : reconstruire le gold à silver constant produit des tables
  identiques à l'octet (vérifié, § 7).
- **Transaction par reconstruction.** `dim_flight`, `dim_passenger`, `dim_date` + `fact_booking` +
  `agg_revenue_daily_airline` se reconstruisent chacune dans un `BEGIN`/`COMMIT`/`ROLLBACK`
  explicite, contrôles qualité bloquants compris avant le `COMMIT` : un contrôle qui échoue annule
  toute la reconstruction, un analyste ne voit donc jamais un état à moitié reconstruit.
  `dim_airport` (fourni, non modifié) reste un simple `SELECT *` sans transaction explicite,
  cohérent avec son statut de modèle de référence.

### Schéma en étoile

```
                dim_date
                   |
dim_airport --+-- fact_booking --+-- dim_passenger
  (double rôle)    |
                dim_flight
                   |
          agg_revenue_daily_airline (agrégat, dérivé de fact_booking + dim_flight)
```

`fact_booking` est le fait central, au grain **une ligne = une réservation** (principe du cours :
le grain le plus fin possible). `dim_airport` y joue un **double rôle** (aéroport de départ et
d'arrivée) : une seule dimension, référencée deux fois par le fait, plutôt que deux dimensions
dupliquées. Diagramme détaillé (PK/FK, colonnes calculées) en § 8.

### `dim_flight` : durée de vol et vol de nuit

Toutes les colonnes de `silver_flights`, plus deux colonnes calculées :
- `is_overnight` (`BOOLEAN`) = `arrival_time < departure_time` — le vol franchit minuit ;
- `duration_minutes` = `date_diff('minute', departure_time, arrival_time)`, `+ 1 440` (24h) si
  `is_overnight` : en l'absence de date d'arrivée distincte dans la source (seules des heures
  `TIME`, sans fuseau), c'est la seule façon de calculer une durée positive pour un vol de nuit.
  27,2 % des vols actifs ont `arrival_time < departure_time` (§ 2) : trop fréquent pour être une
  anomalie, c'est un vol de nuit normal, pas un cas limite à part.

`arrival_time = departure_time` est **bloquant** avant toute reconstruction
(`_check_no_ambiguous_duration`) : la durée serait ambiguë (0 minute ou 24h, impossible à
trancher sans information supplémentaire). Vérifié : 0 cas sur l'ensemble du jeu de données
(`init` + 30 jours) ; le contrôle reste en place pour détecter une dérive future plutôt que de
produire silencieusement une durée fausse.

### `dim_passenger` : âge exact et tranche d'âge, minimisation des PII

Toutes les colonnes de `silver_passengers` **sauf `email`** : les analystes gold n'ont besoin
d'aucune donnée de contact pour les analyses attendues (CA, répartition, durée de vol...) ;
`email` reste disponible en silver pour qui en aurait un besoin opérationnel légitime. Principe du
cours (minimisation des données personnelles) : ne propager en aval que ce dont l'usage a
réellement besoin.

Trois colonnes ajoutées :
- `age_reference_date` : le `last_snapshot_date` de l'entité `passengers` dans
  `pipeline_watermark` — pas `today()`/`now()` (déterminisme du gold), et **pas** un `MAX(...)`
  toutes entités confondues (si `passengers` était resté en retard sur `flights` après un échec
  partiel, un `MAX` global daterait l'âge d'un jour que les données passagers ne reflètent pas
  encore). Échec bruyant si l'entrée `passengers` est absente de `pipeline_watermark` (silver
  jamais exécuté).
- `age` : âge exact en années révolues à `age_reference_date`. `date_diff('year', ...)` de DuckDB
  compte les passages d'année calendaires, pas les années pleines (ex. du 31/12/2000 au
  01/01/2001, il renvoie 1 alors qu'un seul jour s'est écoulé) — inadapté tel quel. Formule
  retenue : `date_part('year', ref) - date_part('year', birth_date)`, corrigée de **1 an en
  moins** si l'anniversaire n'est pas encore passé à la date de référence, détecté en comparant
  `strftime(ref, '%m%d')` à `strftime(birth_date, '%m%d')` (comparaison de chaînes à 4 chiffres,
  donc ordonnée comme des entiers `MMDD`). Comparer des chaînes plutôt que de reconstruire une
  date « anniversaire de l'année de référence » évite l'écueil d'une naissance un 29 février :
  cette date serait invalide dans une année non bissextile, alors que la comparaison `%m%d` reste
  toujours bien définie. Vérifié sur les cas limites : anniversaire la veille/le jour même/le
  lendemain de la référence, et naissance un 29 février (3 passagers concernés dans le jeu de
  données) — résultats corrects dans tous les cas.
- `age_bracket` : `'0-17'`, `'18-25'`, `'26-40'`, `'41-60'`, `'61+'`, dérivé de `age` par un simple
  `CASE`. Bornes choisies pour refléter des segments usuels d'analyse voyageur (mineur, jeune
  adulte, actif, pré-retraite, senior) plutôt qu'un découpage arbitraire à pas constant.

### `dim_date` : dimension calendaire générée

Générée par `generate_series`, de `MIN(booking_date)` (`silver_bookings`) à `MAX(flight_date)`
(`silver_flights`) — 73 jours sur l'état final (2025-08-01 à 2025-10-12 : les vols programmés
dépassent le 30/09, les réservations `init` remontent à août). Colonnes : `date_id` (clé),
`year`, `month`, `day`, `day_of_week` et `day_of_week_name` (`date_part('isodow', ...)` /
`dayname(...)`, convention ISO 1=lundi…7=dimanche, vérifiée explicitement), `is_weekend`
(`day_of_week` dans `{6, 7}`), `week_of_year`.

Construite dans `ingest_bookings.ingest_gold`, juste avant `fact_booking` : aucune des quatre
entités ne possède naturellement une dimension calendaire, et c'est le seul endroit du pipeline
où les deux bornes (`silver_bookings` et `dim_flight`, déjà reconstruite cette passe) sont
disponibles ensemble sans introduire de dépendance croisée entre scripts d'entités.

### `fact_booking` : grain, clés, mesures

Grain : **une ligne = une réservation**. Colonnes :
- `booking_id` ;
- clés étrangères : `passenger_id`, `flight_id`, `departure_airport_id` (repris de
  `silver_bookings.airport_id`), `destination_airport_id` (repris de `dim_flight` : l'aéroport
  d'arrivée est ainsi accessible directement depuis le fait, sans repasser par `flight_id` —
  `dim_airport` à double rôle), `booking_date` et `flight_date` (tous deux vers `dim_date`),
  `currency` (vers `dim_currency`) ;
- dimensions dégénérées : `seat_class`, `booking_channel` (pas d'attribut propre justifiant une
  dimension séparée) ;
- mesures : `amount` (devise d'origine), `amount_eur` (`DECIMAL(12,2)`) =
  `ROUND(amount * dim_currency.rate_to_eur, 2)`, `passenger_age_at_flight` (même formule d'âge
  exact que `dim_passenger.age`, mais référencée à `flight_date` — propre à chaque réservation —
  plutôt qu'au watermark passengers, pertinent puisque `flight_date` varie d'une réservation à
  l'autre) ;
- `insert_timestamp`/`update_timestamp` hérités de `silver_bookings`.

Construit par `LEFT JOIN` (jamais `JOIN`) vers `dim_flight`, `dim_passenger` et `dim_currency` :
un `INNER JOIN` ferait disparaître silencieusement une ligne perdue par erreur de jointure (le
`count(*)` baisserait sans message), alors qu'un `LEFT JOIN` la fait apparaître avec des colonnes
NULL, détectée explicitement par `_check_fact_integrity` juste après (§ 7).

### `agg_revenue_daily_airline` : agrégat CA par jour et par compagnie

Grain : (`booking_date`, `airline`). Colonnes : `nb_bookings`, `revenue_eur`
(`ROUND(SUM(amount_eur), 2)`), `avg_amount_eur` (`ROUND(AVG(amount_eur), 2)`), timestamps
techniques (`MIN(insert_timestamp)`/`MAX(update_timestamp)` des lignes `fact_booking` du groupe).

**Choix de `booking_date` plutôt que `flight_date`** : la question posée (CA par jour et par
compagnie) relève du pilotage commercial — combien de revenu a été généré tel jour — qui se
mesure au moment où la vente est **enregistrée**, pas où le service est **rendu**. Une réservation
faite le 5 septembre pour un vol le 20 septembre contribue au CA du 5, pas du 20. L'alternative par
`flight_date` répondrait à une question différente, tout aussi légitime (quelle charge de revenu
opérationnel tel jour de vol représente-t-il, utile par exemple pour du *yield management*), mais
n'est pas celle retenue ici.

Construite à la fin de `ingest_bookings.ingest_gold`, juste après `fact_booking`, sans modifier
`run_month.py` : `dim_flight` (pour l'`airline`) est déjà à jour à ce stade de la passe, puisque
les `ingest_gold` s'exécutent dans l'ordre fixe `airports, flights, passengers, bookings`.

## 6. Gestion des mises à jour, des suppressions et de l'idempotence

### Option (b) : `update_timestamp` ne bouge que si quelque chose a réellement changé

Le `DO UPDATE` de l'upsert est gardé par une clause `WHERE` :

```sql
ON CONFLICT (id) DO UPDATE SET <colonnes métier> = excluded.<colonnes métier>,
    is_active = true, deleted_date = NULL, update_timestamp = now()
WHERE table.col_1 IS DISTINCT FROM excluded.col_1 OR ... OR table.is_active = false
```

`IS DISTINCT FROM` (plutôt que `<>`) gère correctement les `NULL` des deux côtés. Le
`OR table.is_active = false` couvre la réactivation : une ligne qui réapparaît doit être retouchée
même si tous ses champs sont identiques à avant sa désactivation. Conséquence : **rejouer un jour
sans aucun changement réel laisse la ligne strictement identique, `update_timestamp` compris** — à
la différence du pattern initialement fourni dans `ingest_airports.py`, qui rafraîchissait
`update_timestamp` à chaque passage (seule modification apportée à ce fichier modèle). DuckDB
accepte nativement un `WHERE` sur `DO UPDATE` (vérifié par test direct).

Symétriquement, la désactivation ne cible que les lignes **encore actives**
(`WHERE is_active = true AND ... NOT IN snapshot`) : une ligne déjà inactive n'est jamais retouchée
par un second jour qui ne la contient toujours pas.

### Suppression = désactivation logique, jamais de `DELETE`

Une clé absente du snapshot du jour passe `is_active` à `false` et fige `deleted_date` à la date
**logique** du snapshot traité (le `day` reçu en paramètre, ou `2025-08-31` pour `init` — jamais
`today()`). La ligne reste en base pour préserver l'intégrité référentielle avec les réservations
qui la référencent déjà — principe du cours : une dimension ne supprime jamais physiquement une
ligne référencée par un fait. Une clé qui réapparaît plus tard repasse `is_active = true` et
`deleted_date = NULL` via le chemin de réactivation ci-dessus.

### Watermark : rend la comparaison « snapshot vs état courant » sûre face à l'ordre de rejeu

La stratégie compare le snapshot du jour à l'état **courant** du silver plutôt qu'au fichier de la
veille (plus robuste à un replay isolé du jour déjà traité), avec une contrepartie : un snapshot
plus ancien que l'état courant ne contient pas les clés apparues depuis, qui se retrouveraient
désactivées à tort. Corrigé par une table
`pipeline_watermark(entity PRIMARY KEY, last_snapshot_date, insert_timestamp, update_timestamp)`
(`common.py`) qui mémorise, par entité (`airports`, `flights`, `passengers`), la date du dernier
snapshot effectivement appliqué :

- `snapshot_date > watermark` → traitement normal, puis le watermark avance à `snapshot_date` ;
- `snapshot_date == watermark` → traitement normal (upsert + désactivation déjà idempotents) ;
- `snapshot_date < watermark` → **le job n'ouvre même pas le fichier bronze** : avertissement
  explicite (entité, jour demandé, watermark actuel) sur la sortie standard, **aucune écriture**,
  retour normal de la fonction (pas d'exception) — pour que `run_month.py` continue sur les jours
  suivants sans s'interrompre.

L'avancée du watermark se fait dans la **même transaction** que le chargement du jour : en cas de
`ROLLBACK`, le watermark ne bouge pas non plus. Le watermark lui-même suit l'option (b)
(`IS DISTINCT FROM` sur `last_snapshot_date`) : rejouer le jour déjà au watermark ne touche pas
son `update_timestamp`.

**Effet mesuré** sur trois scénarios (entrepôt porté à l'état du 30/09, avec watermark) :
- rejouer le dernier jour traité, seul : identique à l'octet ;
- rejouer `init` + 30 jours dans l'ordre sur l'entrepôt déjà au 30/09 : identique à l'octet,
  `update_timestamp` compris, sur les trois tables (`airports`, `flights`, `passengers`) — les 30
  jours antérieurs au watermark sont ignorés avec avertissement (90 avertissements = 30 jours × 3
  entités), seul le dernier jour est effectivement rejoué ;
- rejouer un jour ancien après des jours plus récents (05/09 après le 30/09) : no-op strict
  (empreinte identique à l'octet), un avertissement est émis, rien n'est écrit.

### Procédure de backfill pour corriger un jour antérieur au watermark

Le watermark bloque délibérément toute réécriture d'un jour déjà dépassé : il n'existe pas de
mécanisme pour « rouvrir » un jour ancien sans perturber les jours plus récents déjà appliqués.
Pour corriger une erreur détectée sur un jour antérieur au watermark (ex. un mauvais fichier
source livré le 05/09, découvert après coup) : **supprimer `warehouse.duckdb` et rejouer depuis
`bronze/`**, qui conserve tous les CSV bruts tels que téléchargés (c'est la raison d'être de la
couche bronze). Un correctif ciblé (patcher uniquement le jour fautif en place) n'est pas
supporté par ce modèle et n'a pas été implémenté — coût accepté : un replay complet est plus
coûteux en calcul mais toujours correct, et évite toute logique de correction incrémentale propre
au cas limite.

### `bookings` : pourquoi ni watermark ni désactivation

Le watermark et la désactivation résolvent tous deux un problème propre aux **snapshots
complets** : la comparaison au snapshot du jour vs l'état courant du silver dépend de l'ordre dans
lequel les jours sont appliqués. `bookings` n'a ni l'un ni l'autre problème, par construction du
dataset (§ 2) :
- c'est un **delta**, pas un snapshot : chaque jour n'apporte que ses propres clés, il n'y a donc
  rien dont l'ordre de rejeu puisse fausser la comparaison ;
- la source garantit l'**immuabilité** des réservations déjà émises : une clé absente d'un
  snapshot donné n'est jamais synonyme de suppression, donc aucune notion de désactivation ne
  s'applique.

Un `INSERT ... ON CONFLICT DO NOTHING` sur `booking_id` est donc, par construction, **insensible à
l'ordre de rejeu** : traiter le 5 septembre après le 30 septembre (ou l'inverse) produit le même
état final. Vérifié par exécution (§ 7) : rejouer le 05/09 après avoir déjà traité l'ensemble du
mois jusqu'au 30/09 est un no-op strict sur les données (empreinte SHA-256 identique), au prix
éventuel d'un avertissement « rejeu tardif » sur les contrôles qui dépendent d'autres dimensions
(§ 7) — jamais d'une écriture.

### Horodatage

`insert_timestamp`/`update_timestamp` = heure réelle d'exécution (`now()`, stable pour l'ensemble
d'une requête SQL DuckDB). `deleted_date` = date logique du snapshot traité, jamais
`now()`/`today()` : condition de l'idempotence et du backfill. Sur `silver_bookings`,
`update_timestamp` est fixé à `insert_timestamp` dès l'insertion et ne bouge plus jamais : un fait
immuable n'a pas de notion de mise à jour (`deleted_date` n'existe d'ailleurs pas sur cette table,
§ 4). En gold, les timestamps sont toujours dérivés du silver ou d'une source réelle, jamais
recalculés avec `now()` (§ 5).

## 7. Qualité des données et contrôles

### Contrôles en place (`airports`, `flights`, `passengers`)

| Contrôle | Portée | Comportement |
|---|---|---|
| Dérive de schéma (`validate_columns`) | avant toute écriture | colonne manquante ou en trop ⇒ `ValueError`, rien n'est chargé (listes de colonnes propres à EN/FR pour `passengers`) |
| Conversions de type strictes | `flight_date`/`departure_time`/`arrival_time`, `birth_date`/`signup_date` | `CAST` SQL (jamais `TRY_CAST`) pour `flights`, `pd.to_datetime(..., errors="raise")` avec format explicite par source pour `passengers` — valeur non convertible ⇒ échec du job |
| Valeurs catégorielles fermées | genre des passagers | dictionnaire fermé (`Male`/`Homme`, `Female`/`Femme`) ; toute autre valeur fait échouer le job |
| Cohérence inter-sources | `passengers` | un `passenger_id` présent dans EN et FR le même jour fait échouer le job |
| Garde-fou de volume (`check_deactivation_ratio`) | avant upsert | désactiver plus de `MAX_DEACTIVATION_RATIO = 20 %` des lignes actives ⇒ `ValueError`, rien n'est écrit |
| Unicité des clés | toutes | `PRIMARY KEY` sur les tables silver |
| Atomicité | toutes | upsert + désactivation + avancée du watermark dans une transaction unique |
| Watermark | `airports`/`flights`/`passengers` | un jour antérieur au dernier traité est ignoré avec avertissement, jamais appliqué |

Seuil de 20 % choisi avec une large marge par rapport au pire cas observé sur l'exploration (très
inférieur à 20 % sur un seul jour, toutes entités confondues) : suffisant pour laisser passer le
trafic normal, mais bloque un fichier vide ou quasi vide.

**Recette chiffrée au 30/09**, vérifiée par exécution complète (`init` + 30 jours) : `airports`
81/0 inactive ; `flights` 714/18 inactives ; `passengers_en` 1 124/5 inactives ; `passengers_fr`
1 097/2 inactives. Les `deleted_date` et les modifications ont été recalculés indépendamment par
diff jour-à-jour des CSV bronze (sans repasser par le pipeline) : 0 divergence.

| Entité | Modifications métier (diff CSV) | Désactivations | `update_timestamp > insert_timestamp` (pipeline) |
|---|---|---|---|
| `flights` | 21 | 18 | 39 |
| `passengers_en` | 6 (email) | 5 | 11 |
| `passengers_fr` | 5 (2 nom + 3 nationalité) | 2 | 7 |

L'écart entre « modifications métier » et `update_timestamp > insert_timestamp` s'explique
entièrement par les désactivations, qui retouchent elles aussi `update_timestamp`.

### Contrôles en place (`bookings`) : bloquants vs avertissements

Les contrôles sur `bookings` se répartissent en deux familles : certains portent sur le fichier
lui-même (toujours vérifiables sans ambiguïté), d'autres sur sa cohérence avec l'état **courant**
d'autres dimensions (`silver_flights`, `silver_passengers`, `silver_airports`) — un état qui peut
légitimement avoir changé depuis la réservation (vol modifié ou désactivé après coup). Faire
échouer le job sur cette deuxième famille rendrait un rejeu tardif (ou un simple rejeu hors ordre,
§ 6) faussement bloquant pour des données parfaitement valides au moment de la réservation.

| Bloquants (lecture seule, avant toute écriture) | Avertissements (comptés via `common.warn`, jamais bloquants) |
|---|---|
| fichier vide | `airport_id` différent de l'`origin_airport_id` du vol réservé |
| `booking_date` incohérente avec le fichier (hors du jour, ou hors août pour `init`) | `booking_date` postérieure au `flight_date` du vol réservé |
| `amount <= 0` | référence à une dimension désactivée (passager, vol ou aéroport) |
| devise absente de `dim_currency` | `seat_class`/`booking_channel` hors des valeurs observées en exploration |
| `passenger_id`/`flight_id`/`airport_id` absent du silver correspondant (actif ou non) | — |
| `booking_id` déjà connu avec un contenu différent (violation d'immuabilité) | — |

`seat_class`/`booking_channel` restent des avertissements (pas un rejet) car ce ne sont pas des
dictionnaires fermés documentés par le dataset, à la différence du genre des passagers.

**Recette silver complète, vérifiée par exécution** (entrepôt vide, `init` + 30 jours, 4 entités,
dans l'ordre bronze puis silver de `run_month.py`) :
- comptages au 30/09 identiques aux chiffres de référence ci-dessus, `bookings` 38 930 lignes
  (480 pour `init`, puis exactement le nombre de lignes du fichier bronze de chaque jour, 0
  doublon) ;
- 0 avertissement `bookings` pendant le rejeu chronologique normal (`init` + 30 jours), conforme
  aux invariants du dataset (§ 2) ;
- **idempotence, empreinte SHA-256** sur les 5 tables (4 silver + `pipeline_watermark`, colonnes
  techniques comprises) : rejeu du seul dernier jour (30/09) → empreinte identique, 0
  avertissement ; rejeu complet `init` + 30 jours une seconde fois sur l'entrepôt déjà à l'état
  final → empreinte identique à la référence, 119 avertissements apparaissent pendant ce second
  passage (90 watermark attendus pour `airports`/`flights`/`passengers`, + 29 `bookings` de type
  « rejeu tardif » — les dimensions sont déjà à leur état du 30/09 quand on revérifie des
  réservations d'un jour antérieur, exactement le scénario que ces avertissements sont censés
  absorber sans jamais rien modifier) ; rejeu désordonné de `bookings` seul (05/09 après le
  30/09) → empreinte identique, 1 avertissement « rejeu tardif » ;
- tests synthétiques (entrepôt et bronze temporaires, dimensions minimales) sur 6 cas
  (`booking_id` identique avec montant différent, devise `JPY`, `flight_id` inexistant, fichier
  vide, `booking_date` d'un autre jour, réservation valide) : comportement attendu dans tous les
  cas (`ValueError` et `count(*)` inchangé sur les 5 cas invalides, écriture réussie sur le cas
  valide).

### Contrôles en place (gold)

Chaque contrôle s'exécute **dans la même transaction** que la reconstruction qu'il vérifie, avant
le `COMMIT` : un échec annule toute la reconstruction (§ 5).

| Table | Contrôle | Résultat sur le jeu de données complet |
|---|---|---|
| `dim_flight` | 0 vol avec `arrival_time = departure_time` (avant construction) | 0 cas |
| `dim_flight` | `duration_minutes` strictement positif ; avertissement si hors `[Q1 − 1,5×IQR ; Q3 + 1,5×IQR]` | min/max/médiane 60/780/413 min, 0 vol hors bornes |
| `dim_passenger` | `pipeline_watermark` contient une entrée `passengers` (sinon échec) | toujours présente après un premier `ingest_silver` |
| `dim_passenger` | 0 ligne avec `age_bracket` NULL | 0 cas, distribution affichée à chaque reconstruction |
| `fact_booking` | `count(*)` = `count(*)` de `silver_bookings` | 38 930 = 38 930 |
| `fact_booking` | chaque FK (`passenger_id`, `flight_id`, `departure_airport_id`, `destination_airport_id`, `booking_date`, `flight_date`) trouve sa ligne dans la dimension | 0 ligne orpheline |
| `fact_booking` | `amount_eur` jamais NULL, nul ou négatif | 0 cas |
| `agg_revenue_daily_airline` | `SUM(nb_bookings)`/`SUM(revenue_eur)` égalent les totaux de `fact_booking` | égalité stricte |

**Recette gold complète, vérifiée par exécution** (entrepôt vide, `init` + 30 jours, 4 entités,
avec `run_month.py`) :
- exécution de bout en bout en quelques dizaines de secondes (33 à 45 s observées selon la
  machine), 0 erreur, 0 avertissement gold ;
- comptages finaux : `dim_airport` 81, `dim_flight` 714, `dim_passenger` 2 221, `dim_date` 73,
  `fact_booking` 38 930 (= `silver_bookings`), `agg_revenue_daily_airline` 925 lignes ;
- **idempotence** : un second passage complet produit les mêmes 119 avertissements que la recette
  silver (90 watermark + 29 rejeu tardif `bookings`), et des empreintes SHA-256 **identiques à
  l'octet** sur les 12 tables (4 silver + `pipeline_watermark` + `dim_currency` + 6 gold),
  timestamps techniques compris — re-vérifié après le passage de `dim_date` d'une sentinelle fixe
  à des timestamps dérivés des sources (§ 5).

Les requêtes de `sql/analysis/queries_analyse.sql`, exécutées sur le modèle gold, donnent des
résultats cohérents : CA total 13 816 123,96 EUR sur `init` + septembre ; répartition des
réservations Economy (25 335) > Premium Economy (7 008) > Business (5 045) > First (1 542) ;
durée moyenne de vol de 339 à 470 min selon la compagnie (Japan Airlines à Singapore Airlines).

**CA par tranche d'âge : panier moyen plutôt que total.** La requête fournie (n°9) somme
`amount_eur` par `age_bracket` ; comme les tranches n'ont pas la même largeur ni la même
population, cette somme croît mécaniquement avec la taille de la tranche et ne mesure rien sur le
comportement d'achat. La métrique pertinente est le **panier moyen** (`AVG(amount_eur)`) :

| Tranche | Réservations | Panier moyen (EUR) |
|---|---|---|
| 0-17 | 426 | 353,94 |
| 18-25 | 4 422 | 362,83 |
| 26-40 | 8 561 | 358,19 |
| 41-60 | 12 064 | 354,51 |
| 61+ | 13 457 | 350,57 |

Le panier moyen est **stable** (350 à 363 EUR) quelle que soit la tranche d'âge : la hausse du CA
total par tranche observée avec la requête d'origine reflète uniquement la taille croissante de la
population par tranche (2 221 passagers au 30/09 : 23 mineurs contre 763 seniors), pas un effet
de l'âge sur le montant dépensé par réservation.

### Non couvert à ce stade

Un échec **au milieu** d'une transaction (après son ouverture) n'a pas été provoqué
artificiellement dans les tests : la validation de schéma et le garde-fou de volume, principales
causes d'échec attendues, se produisent avant toute écriture. L'atomicité de la transaction
elle-même repose sur les garanties ACID standard de DuckDB plutôt que sur un test dédié.

## 8. Diagrammes du modèle

### Modèle gold (`erDiagram`)

```mermaid
erDiagram
    dim_airport {
        varchar airport_id PK
        varchar iata_code
        varchar airport_name
        varchar city
        varchar country
        boolean is_active "desactivation logique, jamais de DELETE"
        date deleted_date
        timestamp insert_timestamp
        timestamp update_timestamp
    }
    dim_flight {
        varchar flight_id PK
        varchar flight_number
        varchar airline
        varchar origin_airport_id FK
        varchar destination_airport_id FK
        date flight_date
        time departure_time
        time arrival_time
        varchar aircraft_type
        boolean is_overnight "calcule : arrival_time less than departure_time"
        integer duration_minutes "calcule : duree de vol en minutes"
        boolean is_active
        date deleted_date
        timestamp insert_timestamp
        timestamp update_timestamp
    }
    dim_passenger {
        varchar passenger_id PK
        varchar first_name
        varchar last_name
        varchar gender
        varchar nationality
        date birth_date
        date signup_date
        varchar source_system "EN ou FR, tracabilite de la source"
        date age_reference_date "calcule : watermark passengers"
        integer age "calcule : age exact a age_reference_date"
        varchar age_bracket "calcule : tranche d'age"
        boolean is_active
        date deleted_date
        timestamp insert_timestamp
        timestamp update_timestamp
    }
    dim_date {
        date date_id PK
        integer year
        integer month
        integer day
        integer day_of_week
        varchar day_of_week_name
        boolean is_weekend
        integer week_of_year
        timestamp insert_timestamp
        timestamp update_timestamp
    }
    dim_currency {
        varchar currency PK
        double rate_to_eur
    }
    fact_booking {
        varchar booking_id PK
        varchar passenger_id FK
        varchar flight_id FK
        varchar departure_airport_id FK
        varchar destination_airport_id FK
        date booking_date FK
        date flight_date FK
        varchar currency FK
        varchar seat_class "dimension degeneree"
        varchar booking_channel "dimension degeneree"
        decimal amount
        decimal amount_eur "calcule : amount fois rate_to_eur"
        integer passenger_age_at_flight "calcule : age exact a flight_date"
        timestamp insert_timestamp
        timestamp update_timestamp
    }
    agg_revenue_daily_airline {
        date booking_date "grain : une ligne par jour de vente et par compagnie"
        varchar airline
        integer nb_bookings
        decimal revenue_eur
        decimal avg_amount_eur
        timestamp insert_timestamp
        timestamp update_timestamp
    }

    dim_passenger ||--o{ fact_booking : "passenger_id"
    dim_flight ||--o{ fact_booking : "flight_id"
    dim_airport ||--o{ fact_booking : "departure_airport_id"
    dim_airport ||--o{ fact_booking : "destination_airport_id"
    dim_date ||--o{ fact_booking : "booking_date"
    dim_date ||--o{ fact_booking : "flight_date"
    dim_currency ||--o{ fact_booking : "currency"
    dim_airport ||--o{ dim_flight : "origin_airport_id"
    dim_airport ||--o{ dim_flight : "destination_airport_id"
    fact_booking }o..|| agg_revenue_daily_airline : "agrege par booking_date + airline"
```

`agg_revenue_daily_airline` est reliée à `fact_booking` par une ligne en pointillés (relation
« non identifiante ») plutôt qu'une clé étrangère classique : ce n'est pas une table liée par
clé, mais un agrégat **dérivé**, recalculé entièrement à chaque reconstruction (§ 5).

### Pipeline bronze → silver → gold (`flowchart`)

```mermaid
flowchart LR
    SRC["Depot GitHub source\nraw.githubusercontent.com/.../tp-polytech-dataset\ninit/ et 2025-09/*.csv"]

    subgraph BRONZE["Bronze : fichiers CSV bruts, jamais transformes"]
        B_AIRPORTS["bronze/.../airports*.csv"]
        B_FLIGHTS["bronze/.../flights*.csv"]
        B_PASSENGERS["bronze/.../passengers_en|fr*.csv"]
        B_BOOKINGS["bronze/.../bookings*.csv"]
    end

    subgraph SILVER["Silver : une table par entite, warehouse.duckdb"]
        S_AIRPORTS["silver_airports\nupsert + desactivation, watermark"]
        S_FLIGHTS["silver_flights\nupsert + desactivation, watermark"]
        S_PASSENGERS["silver_passengers\nunification EN+FR, upsert + desactivation, watermark"]
        S_BOOKINGS["silver_bookings\ninsert idempotent, sans watermark"]
        S_WATERMARK["pipeline_watermark\nairports, flights, passengers"]
    end

    subgraph GOLD["Gold : schema en etoile, reconstruit en entier"]
        G_AIRPORT["dim_airport"]
        G_FLIGHT["dim_flight\n+ duration_minutes, is_overnight"]
        G_PASSENGER["dim_passenger\n+ age, age_bracket"]
        G_DATE["dim_date"]
        G_FACT["fact_booking\n+ amount_eur, passenger_age_at_flight"]
        G_AGG["agg_revenue_daily_airline"]
    end

    SRC -- fetch_csv : telecharge si absent --> B_AIRPORTS
    SRC -- fetch_csv : telecharge si absent --> B_FLIGHTS
    SRC -- fetch_csv : telecharge si absent --> B_PASSENGERS
    SRC -- fetch_csv : telecharge si absent --> B_BOOKINGS

    B_AIRPORTS -- read_bronze_csv --> S_AIRPORTS
    B_FLIGHTS -- read_bronze_csv --> S_FLIGHTS
    B_PASSENGERS -- read_bronze_csv --> S_PASSENGERS
    B_BOOKINGS -- read_bronze_csv --> S_BOOKINGS

    S_AIRPORTS <-. watermark .-> S_WATERMARK
    S_FLIGHTS <-. watermark .-> S_WATERMARK
    S_PASSENGERS <-. watermark .-> S_WATERMARK

    S_AIRPORTS --> G_AIRPORT
    S_FLIGHTS --> G_FLIGHT
    S_PASSENGERS --> G_PASSENGER
    S_BOOKINGS --> G_DATE
    S_FLIGHTS --> G_DATE
    G_AIRPORT --> G_FACT
    G_FLIGHT --> G_FACT
    G_PASSENGER --> G_FACT
    G_DATE --> G_FACT
    S_BOOKINGS --> G_FACT
    G_FACT --> G_AGG
    G_FLIGHT -. airline .-> G_AGG
```

**Validation syntaxique** : les deux diagrammes ont été rendus avec `@mermaid-js/mermaid-cli`
(`npx -y @mermaid-js/mermaid-cli -i <fichier>.mmd -o <fichier>.svg`, mermaid-cli 12.2.0) en dehors
de ce dépôt, et inspectés visuellement (export PNG) pour confirmer l'absence d'erreur de
grammaire et la lisibilité des deux schémas avant leur intégration ici.

## 9. Limites connues

| Limite | Détail | Conséquence |
|---|---|---|
| Backfill = replay complet | le watermark empêche toute réécriture d'un jour antérieur au dernier traité (§ 6) | corriger un jour ancien exige de supprimer `warehouse.duckdb` et de rejouer tout l'historique depuis `bronze/` ; coûteux si l'historique grandit beaucoup, pas de correction incrémentale (ex. SCD2 avec ré-dérivation partielle) |
| Pas de piste d'audit persistée | un rejeu refusé par le watermark, ou un avertissement `bookings`, n'est journalisé que sur la sortie standard (`WARNING`) | acceptable pour ce TP, à surveiller si `run_month.py` tournait un jour de façon non interactive |
| Durée de vol sans fuseau horaire | `flights.departure_time`/`arrival_time` sont des heures locales (`TIME`), sans fuseau ni date d'arrivée distincte ; `duration_minutes` (§ 5) suppose implicitement un fuseau constant ou des heures déjà ramenées à une référence commune | un vol transcontinental avec changement de fuseau notable pourrait afficher une durée légèrement fausse, non vérifiable avec les colonnes disponibles |
| Contrôle de devise dépendant de l'ordre d'initialisation | `_check_currency_known` suppose `dim_currency` déjà créée par `sql/init/dim_currency.sql` (exécuté par `run_month.py` avant toute ingestion) | appeler `ingest_bookings.ingest_silver` isolément avant cette initialisation échoue avec une erreur DuckDB générique plutôt qu'un message applicatif dédié — sans conséquence tant que `run_month.py` garantit cet ordre |
| Dimensions en SCD Type 1 | `dim_flight`, `dim_passenger`, `dim_airport` ne conservent que la valeur **courante** de chaque ligne | un vol dont l'horaire ou l'avion change après coup apparaît, dans `fact_booking`, avec les valeurs **actuelles** (via `dim_flight`), pas celles en vigueur au moment de la réservation ; c'est l'objet du bonus SCD2 (`valid_from`/`valid_to`), non implémenté |
| `age`/`age_bracket` datés par watermark, pas par le jour courant | référence = `pipeline_watermark.passengers.last_snapshot_date` (§ 5) | si la couche silver `passengers` restait en retard sur `flights`/`bookings` (échec partiel non rejoué), l'âge refléterait un état légèrement périmé par rapport aux réservations les plus récentes — comportement voulu (déterminisme) mais à garder en tête en cas d'incident d'ingestion prolongé |

## 10. Exécution

### Depuis un clone propre

```bash
git clone <url-du-repo>
cd tp-polytech-louguid-berraho
```

**Git Bash / Linux / macOS :**

```bash
python3 -m venv venv
source venv/Scripts/activate      # Git Bash sous Windows
# source venv/bin/activate        # Linux / macOS
pip install -r requirements.txt
```

**Windows PowerShell (équivalent) :**

```powershell
python -m venv venv
.\venv\Scripts\Activate.ps1
pip install -r requirements.txt
```

`requirements.txt` ne contient que `pandas`/`duckdb` (aucune dépendance supplémentaire pour le
cœur du TP).

### Rejouer tout septembre

```bash
python ingestion/run_month.py
```

Télécharge les 155 fichiers sources vers `bronze/` (lors du tout premier lancement ; les
lancements suivants ne retéléchargent que ce qui manque), construit `warehouse.duckdb`, puis
traite couche par couche (bronze des 4 entités, silver des 4 entités, gold des 4 entités) `init`
puis chacun des 30 jours de septembre. Durée observée sur un entrepôt vide, bronze déjà présent :
de l'ordre de 30 à 45 secondes selon la machine. Le script est idempotent : le relancer sans
modification ne change aucune donnée (§ 6 et § 7), seulement des avertissements attendus sur les
jours déjà couverts par le watermark.

### Repartir de zéro (test de reproductibilité complète)

```bash
rm -rf bronze warehouse.duckdb      # Git Bash / Linux / macOS
# Remove-Item -Recurse -Force bronze, warehouse.duckdb   # PowerShell
python ingestion/run_month.py
```

Régénère bronze (re-téléchargement complet) et l'entrepôt depuis un état totalement vide — c'est
le test qui garantit que rien d'indispensable n'a été committé par erreur.

### Interroger l'entrepôt généré

```bash
python -c "import duckdb; print(duckdb.connect('warehouse.duckdb').sql('SHOW ALL TABLES'))"
```

Ou, pour une session interactive :

```bash
python -c "
import duckdb
con = duckdb.connect('warehouse.duckdb', read_only=True)
print(con.sql('SELECT * FROM agg_revenue_daily_airline ORDER BY booking_date LIMIT 10'))
"
```

Les requêtes d'exploration du modèle gold sont dans `sql/analysis/queries_analyse.sql` (non
rendues, données à titre indicatif pour valider la conception).

### Backfill d'un jour antérieur au watermark

Le pipeline ne supporte pas de correction incrémentale d'un jour déjà dépassé par le watermark
(§ 6 et § 9). Procédure : supprimer `warehouse.duckdb` (`bronze/` reste la source de vérité locale
et n'a pas besoin d'être régénéré), puis relancer `python ingestion/run_month.py` pour rejouer
tout l'historique depuis bronze jusqu'à l'état final.

### Ce qui n'est jamais committé

`bronze/` et `warehouse.duckdb` sont exclus par `.gitignore` : tout se régénère en relançant
`run_month.py` depuis un clone propre du repo.
