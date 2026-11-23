# Documentation — Pipeline médaillon compagnie aérienne

## Synthèse des choix

**Fait et dimensions.** Le fait est `fact_booking`, au grain **une ligne = une réservation** (le
plus fin possible dans ce jeu de données) : une réservation est datée et mesurable (`amount`,
`amount_eur`). Son immuabilité est un contrat de la source, pas une observation passive : chaque
réservation n'est livrée qu'une seule fois (38 930 `booking_id` uniques sur `init` + septembre) et
le pipeline **rejette en erreur** toute réservation renvoyée avec un contenu différent de celui
déjà connu — exactement la définition cours d'un fait (« ce qui se passe »). `airport`, `flight`,
`passenger`, `date` et `currency` sont des dimensions : elles décrivent un contexte qui évolue
lentement (1 aéroport modifié, 21 vols modifiés, 11 passagers modifiés sur tout septembre, § 2)
plutôt qu'un événement daté. `airport` et `date` jouent chacun un **double rôle** (aéroport de
départ/d'arrivée, date de réservation/de vol) : une seule dimension référencée deux fois par le
fait, plutôt que deux copies.

**Mises à jour et suppressions.** `airports`/`flights`/`passengers` sont des snapshots complets :
chaque jour est comparé à l'état **courant** du silver et chargé par **upsert conditionnel**
(SCD Type 1 — écrasement, pas d'historique), protégé par un **watermark** par entité qui empêche
un snapshot périmé de désactiver à tort des clés apparues depuis, en cas de rejeu désordonné. Une
clé absente du jour est **désactivée** (`is_active = false`), jamais supprimée physiquement, pour
préserver l'intégrité référentielle avec les réservations qui la référencent déjà ; une clé qui
réapparaît est réactivée. `bookings` est un delta immuable : **insert idempotent**
(`ON CONFLICT DO NOTHING`, un contenu identique rejoué ne fait rien) complété par un **rejet en
erreur** si la clé est déjà connue avec un contenu différent (violation du contrat d'immuabilité).
Ni watermark ni désactivation : un delta immuable est, par nature, **insensible à l'ordre de
rejeu** — chaque jour n'apporte que ses propres clés, il n'y a donc rien dont l'ordre de traitement
puisse fausser la comparaison (§ 6).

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
entrepôt DuckDB unique (`warehouse.duckdb`), selon le pattern **médaillon** :

| Couche | Contenu | Principe directeur |
|---|---|---|
| **Bronze** | CSV tels que téléchargés (`bronze/`) | ne jamais altérer le brut — tout l'historique reste rejouable depuis zéro |
| **Silver** | une table par entité, schéma unique | schema drift détecté et bloquant, stratégie de chargement adaptée à chaque source, idempotence paramétrée par une date |
| **Gold** | schéma en étoile + table d'agrégation | grain le plus fin possible, colonnes calculées, reconstruction complète et déterministe depuis l'état courant du silver |

Chaque entité (`airports`, `flights`, `passengers`, `bookings`) a son script dans `ingestion/`,
exposant `ingest_bronze`/`ingest_silver`/`ingest_gold`. Chaque fonction ne lit que ce que la
précédente a **persisté sur disque** (fichier bronze, puis table silver) — jamais un objet Python
passé directement d'une étape à l'autre, ce qui rend chaque étape rejouable et testable
indépendamment (même principe qu'un orchestrateur par assets matérialisés, cf. bonus Dagster
évoqué dans le code fourni).

`ingest_bronze`/`ingest_silver` sont **paramétrées par une date** et idempotentes (jamais
`now()`/`today()` dans la logique métier — condition du backfill, § 6). `ingest_gold` ne prend pas
de date : elle reconstruit chaque table entièrement depuis l'état **courant** du silver.

## 2. Sources et observations

Jeu de données synthétique (seed fixe) simulant un mois (septembre 2025), 155 fichiers CSV :
`init/` (état au 2025-08-31, noms sans date) et `2025-09/<entite>_YYYY-MM-DD.csv` pour chaque jour.
Téléchargés depuis `https://raw.githubusercontent.com/kevinl75/tp-polytech-dataset/main/...` ; la
copie locale `../dataset/` n'a servi qu'à l'exploration, jamais lue par le pipeline.

| Fichier | Colonnes | Clé |
|---|---|---|
| `airports` | `airport_id, iata_code, airport_name, city, country` | `airport_id` |
| `flights` | `flight_id, flight_number, airline, origin_airport_id, destination_airport_id, flight_date, departure_time, arrival_time, aircraft_type` | `flight_id` |
| `passengers_en` | `passenger_id, first_name, last_name, gender, nationality, email, birth_date, signup_date` | `passenger_id` |
| `passengers_fr` | `id_passager, prenom, nom, genre, nationalite, email, date_naissance, date_inscription` | `id_passager` |
| `bookings` | `booking_id, passenger_id, flight_id, airport_id, seat_class, amount, currency, booking_date, booking_channel` | `booking_id` |

Formats : `flights.departure_time`/`arrival_time` en `HH:MM` sans fuseau horaire ; `passengers_en`
en dates `YYYY-MM-DD`/genre `Male`/`Female` ; `passengers_fr` en dates `DD/MM/YYYY`/genre
`Homme`/`Femme`. `passengers_fr.csv` est un fichier UTF-8 valide (le mojibake constaté dans un
terminal Windows n'est qu'un problème d'affichage, vérifié et écarté). Aucune cellule vide, aucun
doublon, aucune dérive de schéma sur les 30 jours.

**Snapshot ou delta ?** `airports`/`flights`/`passengers_en`/`passengers_fr` sont des **snapshots
complets** (le fichier du jour contient tout l'historique connu) ; `bookings` est un **delta du
jour** (`booking_date` n'a qu'une seule valeur par fichier journalier, vérifié). Cette distinction,
tirée des données et non du README, conditionne tous les choix de chargement du § 4.

| Entité | Lignes `init` | Ajouts (mois) | Disparitions | Modifications | Colonnes modifiées |
|---|---|---|---|---|---|
| `airports` | 80 | +1 | 0 | 1 | `airport_name` |
| `flights` | 420 | +294 | −18 | 21 | `departure_time`, `arrival_time`, `aircraft_type`, `flight_date` |
| `passengers_en` | 900 | +224 | −5 | 6 | `email` (6/6) |
| `passengers_fr` | 900 | +197 | −2 | 5 | `nom` (×2), `nationalite` (×3) |
| `bookings` | 480 (août) | 38 450 sur septembre | — (immuable) | — (immuable) | — |

État final au 30/09/2025 : `airports` 81 (0 inactive) ; `flights` 714 dont 18 inactives (696
actives) ; `passengers_en` 1 124 dont 5 inactives ; `passengers_fr` 1 097 dont 2 inactives ;
`bookings` 38 930 (0 doublon de `booking_id` sur `init` + septembre). 27,2 % des vols actifs
(189/696) ont `arrival_time < departure_time` : un passage de minuit, pas une anomalie — trop
fréquent pour être un cas limite (§ 5).

**`passengers_en` vs `passengers_fr`.** Deux schémas pour deux systèmes sources (CRM EN/FR) sur la
même population, colonnes renommées (détail § 4) ; `email` nommée identiquement dans les deux. Les
séquences `passenger_id`/`id_passager` sont globales et disjointes (0 id en commun vérifié) : la
consolidation porte sur le schéma, pas sur la déduplication d'identifiants.

**Intégrité des `bookings`**, vérifiée sur `init` + 30 jours (contre les fichiers **du même
jour**) : 0 `flight_id`/`passenger_id`/`airport_id` invalide, 0 cas `airport_id ≠
origin_airport_id` du vol réservé, 0 cas `booking_date > flight_date`. Trois devises (`EUR`,
`USD`, `GBP`), aucune autre ; `amount` toujours strictement positif (72,0 à 3 078,9).

## 3. Bronze

La couche bronze stocke les CSV sources **tels que téléchargés**, sans aucune transformation, dans
`bronze/<subdir>/<filename>`. Principe du cours appliqué : ne jamais altérer le brut, pour que
l'historique complet reste rejouable sans dépendre de la disponibilité future de la source
distante.

- `common.fetch_csv(subdir, filename)` télécharge **seulement si le fichier n'est pas déjà
  présent**, écrit dans un fichier temporaire puis le renomme de façon atomique (`os.replace`) —
  un téléchargement interrompu ne laisse jamais de fichier partiel. Échoue explicitement sur
  erreur HTTP ou contenu vide ; relit toujours le fichier final depuis le disque.
- Chaque `ingest_bronze(day, init)` résout le chemin via `_snapshot_file`/`_snapshot_files` (même
  pattern que `ingest_airports.py`) et appelle `fetch_csv` — deux fichiers pour `passengers`.
- Idempotence vérifiée : rejouer un jour déjà présent ne retélécharge rien (dates de modification,
  interception des appels réseau) ; supprimer un seul fichier de `bronze/` ne retélécharge que lui.

## 4. Silver, stratégie de chargement par entité

| Entité | Nature de la source | Stratégie | Pourquoi |
|---|---|---|---|
| `airports`, `flights`, `passengers` | snapshot complet | upsert conditionnel + désactivation logique | le fichier du jour contient tout l'état connu : comparer au silver courant permet de détecter apparitions, modifications et disparitions |
| `bookings` | delta immuable du jour | insert idempotent | chaque jour n'apporte que ses propres clés, jamais corrigées a posteriori par la source (§ 2) : rien à comparer, rien à désactiver |

Le bronze est relu via deux fonctions distinctes de `common.py` : `fetch_csv` (télécharge si
absent, réservée aux `ingest_bronze`) et `read_bronze_csv` (relit un fichier **déjà présent**,
lève `FileNotFoundError` sinon, utilisée par tous les `ingest_silver`) — évite qu'un
`ingest_silver` lancé seul ne déclenche un téléchargement silencieux.
`common.validate_columns(df, expected_cols, entity_name)` compare les colonnes du snapshot à une
liste explicite et lève `ValueError` au moindre écart, avant toute écriture : principe du cours,
schema drift détecté, échec bruyant plutôt qu'un `SELECT *` qui chargerait un schéma partiel en
silence.

**`airports` et `flights` : upsert + désactivation.** Même schéma de colonnes techniques
(`is_active`, `deleted_date`, `insert_timestamp`, `update_timestamp`) et même algorithme, appliqué
à l'état **courant** du silver (pas au fichier de la veille, § 6) : clé absente → `INSERT` ; clé
connue → `ON CONFLICT DO UPDATE`, qui ne retouche la ligne que si une colonne métier diffère ou si
elle était inactive (détail § 6) ; clé active absente du snapshot → désactivée, jamais supprimée.
`silver_flights` caste `flight_date`/`departure_time`/`arrival_time` avec `CAST` (jamais
`TRY_CAST` : une valeur non convertible doit faire échouer le job, pas devenir `NULL` en silence,
§ 7). Chaque chargement s'exécute dans une transaction explicite (`BEGIN`/`COMMIT`, `ROLLBACK` sur
exception).

**`passengers` : unification EN/FR.** Une seule table `silver_passengers` (`passenger_id`
`PRIMARY KEY`, colonnes unifiées + `source_system` `'EN'`/`'FR'`). Chaque source a sa propre
validation de schéma avant unification :

| Transformation | Détail |
|---|---|
| Renommage | `id_passager→passenger_id`, `prenom→first_name`, `nom→last_name`, `genre→gender`, `nationalite→nationality`, `date_naissance→birth_date`, `date_inscription→signup_date` |
| Genre | dictionnaire fermé : `Male`/`Homme → 'Male'`, `Female`/`Femme → 'Female'` ; toute autre valeur fait échouer le job |
| Dates | `pd.to_datetime(..., format=fmt, errors="raise")`, format explicite par source — pas de coercition silencieuse vers `NaT` |
| Collision d'identifiants | un `passenger_id` présent dans EN **et** FR le même jour fait échouer le job : signal de corruption, les deux séquences sont censées être disjointes (§ 2) |

Le snapshot de comparaison est l'union EN+FR du jour (`pd.concat`), puis le même algorithme
upsert + désactivation que `flights`, sur `passenger_id`.

**`bookings` : insert idempotent.** `silver_bookings` (`booking_id` `PRIMARY KEY`, `amount` recasté
en `DECIMAL(10,2)`, `update_timestamp` figé à l'insertion — un fait immuable n'a pas de notion de
mise à jour) se charge par `INSERT ... ON CONFLICT (booking_id) DO NOTHING`, après des contrôles
en lecture seule (§ 7) : un `booking_id` déjà présent avec un contenu **identique** est un simple
rejeu (l'`INSERT` ne fait rien) ; avec un contenu **différent**, le job échoue bruyamment
(`_check_immutable`), avant toute écriture.

## 5. Gold, modèle en étoile et colonnes calculées

### Principe de reconstruction

Chaque table gold est **reconstruite en entier** depuis l'état courant du silver
(`CREATE OR REPLACE TABLE ... AS SELECT ...`), sans date en paramètre. `run_month.py` appelle les
quatre `ingest_gold()` dans l'ordre `airports, flights, passengers, bookings` à chaque passage :
`dim_flight`, `dim_passenger` et `dim_airport` sont donc à jour quand `fact_booking` (construite
en dernier par `ingest_bookings.ingest_gold`) en dépend.

Deux garanties transversales : **timestamps déterministes, jamais `now()`** (dimensions et fait
héritent de `insert_timestamp`/`update_timestamp` du silver, agrégat et `dim_date` prennent
`MIN`/`MAX` de leurs sources — reconstruire à silver constant produit donc des tables identiques à
l'octet, § 7) et **une transaction par reconstruction**, contrôles bloquants compris avant le
`COMMIT` (`dim_airport`, fourni et non modifié, reste un simple `SELECT *` sans transaction,
cohérent avec son statut de modèle de référence).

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

`fact_booking` est le fait central, au grain **une ligne = une réservation** (le plus fin
possible). `dim_airport` y joue un **double rôle** (départ/arrivée) : une seule dimension
référencée deux fois, plutôt que deux copies. Diagramme détaillé (PK/FK, colonnes calculées) en
§ 8.

### `dim_flight` : durée de vol et vol de nuit

Toutes les colonnes de `silver_flights`, plus `is_overnight` (`arrival_time < departure_time`) et
`duration_minutes` (`date_diff('minute', departure_time, arrival_time)`, `+ 1 440` si
`is_overnight`) — en l'absence de date d'arrivée distincte dans la source (seules des heures
`TIME`, sans fuseau), c'est la seule façon de calculer une durée positive pour un vol de nuit.
27,2 % des vols actifs sont concernés (§ 2) : trop fréquent pour être une anomalie.
`arrival_time = departure_time` est **bloquant** (durée ambiguë, 0 cas observé) : le contrôle reste
en place pour détecter une dérive future plutôt que de produire silencieusement une durée fausse.

### `dim_passenger` : âge exact et tranche d'âge, minimisation des PII

Toutes les colonnes de `silver_passengers` **sauf `email`** (minimisation des données
personnelles : les analyses gold attendues — CA, répartition, durée de vol — n'en ont pas besoin ;
`email` reste disponible en silver). Trois colonnes ajoutées :
- `age_reference_date` : le `last_snapshot_date` de `passengers` dans `pipeline_watermark` — jamais
  `today()`/`now()` (déterminisme), et jamais un `MAX(...)` toutes entités confondues (si
  `passengers` était en retard sur `flights` après un échec partiel, un `MAX` global daterait
  l'âge d'un jour que les données passagers ne reflètent pas encore) ;
- `age` : âge exact en années révolues, `date_part('year', ref) - date_part('year', birth_date)`
  corrigé de 1 an si l'anniversaire n'est pas encore passé, détecté par comparaison de chaînes
  `strftime(..., '%m%d')` plutôt que reconstruction d'une date anniversaire (qui serait invalide
  pour une naissance un 29 février dans une année non bissextile) — vérifié sur ces cas limites ;
- `age_bracket` : `'0-17'`/`'18-25'`/`'26-40'`/`'41-60'`/`'61+'`, segments usuels d'analyse
  voyageur plutôt qu'un découpage arbitraire à pas constant.

### `dim_date` : dimension calendaire générée

Générée par `generate_series`, de `MIN(booking_date)` à `MAX(flight_date)` — 73 jours sur l'état
final (2025-08-01 à 2025-10-12, les vols programmés dépassant le 30/09). Colonnes calendaires
standard (`day_of_week`/`day_of_week_name`/`is_weekend` en convention ISO, vérifiée). Construite
dans `ingest_bookings.ingest_gold`, juste avant `fact_booking` : seul endroit du pipeline où les
deux bornes (`silver_bookings`, `dim_flight` déjà reconstruite cette passe) sont disponibles
ensemble sans dépendance croisée entre scripts d'entités.

### `fact_booking` : grain, clés, mesures

Grain **une ligne = une réservation**. Clés étrangères : `passenger_id`, `flight_id`,
`departure_airport_id` (repris de `silver_bookings.airport_id`), `destination_airport_id` (repris
de `dim_flight`, aéroport à double rôle), `booking_date`/`flight_date` (vers `dim_date`),
`currency`. Dimensions dégénérées `seat_class`/`booking_channel`. Mesures : `amount`, `amount_eur`
(`DECIMAL(12,2)`) = `ROUND(amount * dim_currency.rate_to_eur, 2)`, `passenger_age_at_flight`
(même formule que `dim_passenger.age`, référencée à `flight_date` — variable par réservation —
plutôt qu'au watermark passengers). Construit par `LEFT JOIN` (jamais `JOIN`) vers `dim_flight`,
`dim_passenger`, `dim_currency` : un `INNER JOIN` ferait disparaître silencieusement une ligne
perdue par erreur de jointure, alors qu'un `LEFT JOIN` la fait apparaître en NULL, détectée par
`_check_fact_integrity` (§ 7).

### `agg_revenue_daily_airline` : agrégat CA par jour et par compagnie

Grain (`booking_date`, `airline`) : `nb_bookings`, `revenue_eur`, `avg_amount_eur`. Choix de
`booking_date` plutôt que `flight_date` : le pilotage commercial du CA se mesure au moment où la
vente est **enregistrée**, pas où le service est **rendu** (une réservation du 5 pour un vol du 20
contribue au CA du 5, pas du 20) ; `flight_date` répondrait à une question différente (charge de
revenu par jour de vol), tout aussi légitime mais non retenue. Construite à la fin de
`ingest_bookings.ingest_gold`, juste après `fact_booking`, sans modifier `run_month.py`
(`dim_flight` est déjà à jour à ce stade de la passe).

## 6. Gestion des mises à jour, des suppressions et de l'idempotence

**Option (b) : `update_timestamp` ne bouge que si quelque chose a réellement changé.**

```sql
ON CONFLICT (id) DO UPDATE SET <colonnes métier> = excluded.<colonnes métier>,
    is_active = true, deleted_date = NULL, update_timestamp = now()
WHERE table.col_1 IS DISTINCT FROM excluded.col_1 OR ... OR table.is_active = false
```

`IS DISTINCT FROM` gère correctement les `NULL` des deux côtés ; `OR is_active = false` couvre la
réactivation (une ligne qui réapparaît doit être retouchée même si tous ses champs sont
identiques). Conséquence : **rejouer un jour sans changement réel laisse la ligne strictement
identique, `update_timestamp` compris** — à la différence du pattern initialement fourni dans
`ingest_airports.py`, qui le rafraîchissait à chaque passage (seule modification apportée à ce
fichier modèle). La désactivation, symétriquement, ne cible que les lignes encore actives.

**Suppression = désactivation logique, jamais de `DELETE`.** Une clé absente du snapshot du jour
passe `is_active` à `false` et fige `deleted_date` à la date **logique** du snapshot (jamais
`today()`). La ligne reste en base pour préserver l'intégrité référentielle avec les réservations
qui la référencent déjà — principe du cours : une dimension ne supprime jamais physiquement une
ligne référencée par un fait. Une clé qui réapparaît repasse `is_active = true`.

**Watermark.** Comparer au silver **courant** plutôt qu'au fichier de la veille est plus robuste à
un replay isolé, mais un snapshot plus ancien que l'état courant ne contient pas les clés apparues
depuis, qui se retrouveraient désactivées à tort. `pipeline_watermark(entity PRIMARY KEY,
last_snapshot_date, insert_timestamp, update_timestamp)` mémorise, par entité (`airports`,
`flights`, `passengers`), la date du dernier snapshot appliqué : un jour antérieur au watermark
n'est **ni lu ni écrit** (avertissement, pas d'exception, pour que `run_month.py` continue sur les
jours suivants) ; l'avancée du watermark se fait dans la **même transaction** que le chargement.
Effet mesuré : rejouer `init` + 30 jours sur un entrepôt déjà au 30/09 est désormais identique à
l'octet (les jours antérieurs au watermark sont ignorés avec avertissement), comme un rejeu
désordonné d'un seul jour ancien (§ 7).

**Backfill.** Le watermark interdit délibérément toute réécriture d'un jour déjà dépassé — il
n'existe pas de mécanisme pour « rouvrir » un jour ancien sans perturber les jours plus récents
déjà appliqués. Correction : **supprimer `warehouse.duckdb` et rejouer depuis `bronze/`**, qui
conserve tout l'historique brut. Un correctif ciblé (patcher uniquement le jour fautif) n'est pas
supporté par ce modèle — coût accepté : un replay complet est plus coûteux en calcul mais toujours
correct, et évite toute logique de correction incrémentale.

**`bookings` : ni watermark ni désactivation.** Ces deux mécanismes résolvent un problème propre
aux **snapshots complets** (dépendance à l'ordre de rejeu). `bookings` est un delta immuable
(§ 2) : chaque jour n'apporte que ses propres clés, il n'y a donc rien dont l'ordre de traitement
puisse fausser la comparaison, et une clé absente d'un snapshot donné n'est jamais synonyme de
suppression. `INSERT ... ON CONFLICT DO NOTHING` sur `booking_id` est donc, par construction,
**insensible à l'ordre de rejeu** : vérifié par exécution (§ 7), rejouer un jour ancien après le
30/09 est un no-op strict sur les données (empreinte SHA-256 identique), au prix éventuel d'un
avertissement « rejeu tardif » sur les contrôles qui dépendent d'autres dimensions.

**Horodatage.** `insert_timestamp`/`update_timestamp` = heure réelle d'exécution (`now()`) ;
`deleted_date` = date logique du snapshot traité, jamais `now()`/`today()` : condition de
l'idempotence et du backfill. Sur `silver_bookings`, `update_timestamp` est figé à
`insert_timestamp` dès l'insertion (un fait immuable n'a pas de notion de mise à jour). En gold,
les timestamps sont toujours dérivés du silver ou d'une source réelle, jamais recalculés avec
`now()` (§ 5).

## 7. Qualité des données et contrôles

### Contrôles en place (`airports`, `flights`, `passengers`)

| Contrôle | Portée | Comportement |
|---|---|---|
| Dérive de schéma (`validate_columns`) | avant toute écriture | colonne manquante ou en trop ⇒ `ValueError`, rien n'est chargé (listes propres à EN/FR pour `passengers`) |
| Conversions de type strictes | dates/heures de `flights`/`passengers` | `CAST` SQL (jamais `TRY_CAST`), `pd.to_datetime(..., errors="raise")` avec format explicite — valeur non convertible ⇒ échec du job |
| Valeurs catégorielles fermées | genre des passagers | dictionnaire fermé ; toute autre valeur fait échouer le job |
| Cohérence inter-sources | `passengers` | un `passenger_id` présent dans EN et FR le même jour fait échouer le job |
| Garde-fou de volume (`check_deactivation_ratio`) | avant upsert | désactiver plus de `MAX_DEACTIVATION_RATIO = 20 %` des lignes actives ⇒ `ValueError`, rien n'est écrit (seuil choisi avec une large marge par rapport au pire cas observé à l'exploration) |
| Unicité des clés | toutes | `PRIMARY KEY` sur les tables silver |
| Atomicité | toutes | upsert + désactivation + avancée du watermark dans une transaction unique |
| Watermark | `airports`/`flights`/`passengers` | un jour antérieur au dernier traité est ignoré avec avertissement, jamais appliqué |

### Contrôles en place (`bookings`) : bloquants vs avertissements

Les contrôles qui dépendent de l'état **courant** d'une autre dimension (vol modifié ou désactivé
depuis la réservation) restent des avertissements plutôt que des rejets : les faire échouer
rendrait un rejeu tardif faussement bloquant pour des données valides au moment de la réservation.

| Bloquants (lecture seule, avant toute écriture) | Avertissements (comptés via `common.warn`) |
|---|---|
| fichier vide | `airport_id` différent de l'`origin_airport_id` du vol réservé |
| `booking_date` incohérente avec le fichier | `booking_date` postérieure au `flight_date` du vol réservé |
| `amount <= 0` | référence à une dimension désactivée |
| devise absente de `dim_currency` | `seat_class`/`booking_channel` hors des valeurs observées (pas un dictionnaire fermé documenté, à la différence du genre) |
| FK (`passenger_id`/`flight_id`/`airport_id`) absente du silver (actif ou non) | — |
| `booking_id` déjà connu avec un contenu différent | — |

### Contrôles en place (gold)

Chaque contrôle s'exécute **dans la même transaction** que la reconstruction qu'il vérifie, avant
le `COMMIT` : un échec annule toute la reconstruction (§ 5).

| Table | Contrôle |
|---|---|
| `dim_flight` | 0 vol `arrival_time = departure_time` (avant construction) ; `duration_minutes` strictement positif, avertissement si hors `[Q1 − 1,5×IQR ; Q3 + 1,5×IQR]` |
| `dim_passenger` | `pipeline_watermark` contient une entrée `passengers` (sinon échec) ; 0 ligne `age_bracket` NULL |
| `fact_booking` | `count(*)` = `count(*)` de `silver_bookings` ; chaque FK trouve sa ligne dans la dimension ; `amount_eur` jamais NULL/nul/négatif |
| `agg_revenue_daily_airline` | `SUM(nb_bookings)`/`SUM(revenue_eur)` égalent les totaux de `fact_booking` |

### Résultats de la recette (exécution complète, entrepôt vide, `init` + 30 jours, 4 entités)

| Vérification | Résultat |
|---|---|
| Comptages silver au 30/09 | `airports` 81/0 inactive ; `flights` 714/18 ; `passengers_en` 1 124/5 ; `passengers_fr` 1 097/2 ; `bookings` 38 930 (0 doublon) — identiques à un diff CSV indépendant (hors pipeline) |
| Modifications métier vs technique | `flights` 21 modifs/18 désact./39 `update_timestamp>insert` ; `passengers_en` 6/5/11 ; `passengers_fr` 5/2/7 (écart expliqué par les désactivations, qui retouchent aussi `update_timestamp`) |
| Idempotence (empreinte SHA-256) | silver (5 tables) et gold (12 tables, dont `dim_currency` et `pipeline_watermark`) identiques **à l'octet** après un second passage complet, timestamps techniques compris — y compris après la correction du timestamp de `dim_date` (§ 5) |
| Avertissements au second passage | 0 pendant le rejeu chronologique normal ; 119 au second passage complet (90 watermark pour `airports`/`flights`/`passengers` + 29 « rejeu tardif » `bookings`) ; 1 sur un rejeu désordonné isolé (05/09 après le 30/09) |
| Tests synthétiques `bookings` | 6 cas (immuabilité violée, devise `JPY`, FK inexistante, fichier vide, `booking_date` incohérente, cas valide) : comportement attendu dans tous les cas |
| Contrôles gold | 0 écart sur les 4 lignes de la table « Contrôles en place (gold) » ci-dessus ; `duration_minutes` min/max/médiane 60/780/413 min, 0 vol hors bornes IQR |
| Comptages gold finaux | `dim_airport` 81, `dim_flight` 714, `dim_passenger` 2 221, `dim_date` 73, `fact_booking` 38 930 (= `silver_bookings`), `agg_revenue_daily_airline` 925 |
| Exécution de bout en bout | 30 à 45 s selon la machine, 0 erreur, 0 avertissement gold |
| Requêtes d'analyse (`sql/analysis/queries_analyse.sql`) | CA total 13 816 123,96 EUR ; Economy (25 335) > Premium Economy (7 008) > Business (5 045) > First (1 542) ; durée moyenne de vol 339 à 470 min selon la compagnie |

**CA par tranche d'âge : panier moyen plutôt que total.** La requête fournie (n°9) somme
`amount_eur` par `age_bracket` ; les tranches n'ayant ni la même largeur ni la même population,
cette somme croît mécaniquement avec la taille de la tranche et ne mesure rien sur le comportement
d'achat. La métrique pertinente est le **panier moyen** (`AVG(amount_eur)`) :

| Tranche | Réservations | Panier moyen (EUR) |
|---|---|---|
| 0-17 | 426 | 353,94 |
| 18-25 | 4 422 | 362,83 |
| 26-40 | 8 561 | 358,19 |
| 41-60 | 12 064 | 354,51 |
| 61+ | 13 457 | 350,57 |

Le panier moyen est **stable** (350 à 363 EUR) quelle que soit la tranche : la hausse du CA total
par tranche observée avec la requête d'origine reflète uniquement la taille croissante de la
population par tranche (2 221 passagers au 30/09 : 23 mineurs contre 763 seniors), pas un effet de
l'âge sur le montant dépensé par réservation.

**Non couvert à ce stade.** Un échec **au milieu** d'une transaction n'a pas été provoqué
artificiellement : la validation de schéma et le garde-fou de volume, principales causes d'échec
attendues, se produisent avant toute écriture. L'atomicité elle-même repose sur les garanties ACID
standard de DuckDB plutôt que sur un test dédié.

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
        date booking_date PK "grain : une ligne par jour de vente et par compagnie"
        varchar airline PK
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
clé, mais un agrégat **dérivé**, recalculé entièrement à chaque reconstruction (§ 5). `dim_currency`
n'a pas de colonnes `insert_timestamp`/`update_timestamp` : c'est une table de référence fournie
(`sql/init/dim_currency.sql`), pas une table produite par le pipeline.

### Pipeline bronze → silver → gold (`flowchart`)

```mermaid
flowchart LR
    SRC["Depot GitHub source<br/>raw.githubusercontent.com/.../tp-polytech-dataset<br/>init/ et 2025-09/*.csv"]

    subgraph BRONZE["Bronze : fichiers CSV bruts, jamais transformes"]
        B_AIRPORTS["bronze/.../airports*.csv"]
        B_FLIGHTS["bronze/.../flights*.csv"]
        B_PASSENGERS["bronze/.../passengers_en|fr*.csv"]
        B_BOOKINGS["bronze/.../bookings*.csv"]
    end

    subgraph SILVER["Silver : une table par entite, warehouse.duckdb"]
        S_AIRPORTS["silver_airports<br/>upsert + desactivation, watermark"]
        S_FLIGHTS["silver_flights<br/>upsert + desactivation, watermark"]
        S_PASSENGERS["silver_passengers<br/>unification EN+FR, upsert + desactivation, watermark"]
        S_BOOKINGS["silver_bookings<br/>insert idempotent, sans watermark"]
        S_WATERMARK["pipeline_watermark<br/>airports, flights, passengers"]
    end

    subgraph GOLD["Gold : schema en etoile, reconstruit en entier"]
        G_AIRPORT["dim_airport"]
        G_FLIGHT["dim_flight<br/>+ duration_minutes, is_overnight"]
        G_PASSENGER["dim_passenger<br/>+ age, age_bracket"]
        G_DATE["dim_date"]
        G_FACT["fact_booking<br/>+ amount_eur, passenger_age_at_flight"]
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
| Pas de droit à l'effacement (RGPD) | la désactivation logique (§ 6) conserve indéfiniment les données personnelles d'un passager supprimé à la source : `silver_passengers` garde la ligne (`is_active = false`), et le CSV source reste en bronze tel que téléchargé (§ 3, principe « ne jamais altérer le brut ») | une vraie demande d'effacement ne peut pas être traitée par le mécanisme de désactivation existant, qui est fait pour préserver l'historique, pas l'effacer ; elle exigerait une purge dédiée (suppression physique en silver **et** en bronze, hors du flux normal), suivie d'une reconstruction du gold. La minimisation déjà en place (`dim_passenger` sans `email`, § 5) réduit l'exposition en aval mais ne supprime rien en amont |

## 10. Exécution

**Depuis un clone propre :**

```bash
git clone <url-du-repo> && cd tp-polytech-louguid-berraho
python3 -m venv venv
source venv/Scripts/activate      # Git Bash sous Windows ; venv/bin/activate sous Linux/macOS
pip install -r requirements.txt   # pandas + duckdb uniquement
```

Sous PowerShell : `python -m venv venv`, `.\venv\Scripts\Activate.ps1`, puis le même
`pip install -r requirements.txt`.

**Versions testées** : duckdb 1.4.4 et 2.0.1, pandas 2.2 et 3.1 — les quatre combinaisons,
exécution complète de `run_month.py` depuis un entrepôt vide, comptages identiques dans les
quatre cas ; empreintes SHA-256 des 12 tables vérifiées identiques sur deux passages consécutifs
pour la combinaison par défaut (duckdb 2.0.1 + pandas 3.1, celle installée par
`pip install -r requirements.txt` sans épinglage). `requirements.txt` fixe `duckdb>=1.4.4` —
relevé depuis la borne d'origine (`duckdb>=0.10`), incompatible avec le code tel qu'écrit :
`CAST(... AS TIME)` sur les heures au format `HH:MM` de la source et la lecture des colonnes
texte de pandas ≥ 3 par `con.register()` ne sont prises en charge par DuckDB qu'à partir de,
respectivement, 1.1.0 et 1.4.4. C'est, avec l'option (b) de `ingest_airports.ingest_silver`
(§ 6), la seule modification apportée à un fichier fourni.

**Rejouer tout septembre :**

```bash
python ingestion/run_month.py
```

Télécharge les 155 fichiers sources vers `bronze/` (une fois ; les lancements suivants ne
retéléchargent que ce qui manque), construit `warehouse.duckdb`, traite couche par couche
(bronze → silver → gold) `init` puis chacun des 30 jours. Durée observée sur un entrepôt vide,
bronze déjà présent : 30 à 45 secondes selon la machine. Idempotent : un relancement sans
modification ne change aucune donnée (§ 6, § 7), seulement des avertissements attendus sur les
jours déjà couverts par le watermark.

**Repartir de zéro (test de reproductibilité complète) :**

```bash
rm -rf bronze warehouse.duckdb      # Remove-Item -Recurse -Force bronze, warehouse.duckdb sous PowerShell
python ingestion/run_month.py
```

Régénère bronze (re-téléchargement complet) et l'entrepôt depuis un état vide — le test qui
garantit que rien d'indispensable n'a été committé par erreur.

**Interroger l'entrepôt généré :**

```bash
python -c "import duckdb; print(duckdb.connect('warehouse.duckdb').sql('SHOW ALL TABLES'))"
```

Requêtes d'exploration du modèle gold : `sql/analysis/queries_analyse.sql` (non rendues,
indicatives).

**Backfill d'un jour antérieur au watermark :** pas de correction incrémentale (§ 6, § 9) —
supprimer `warehouse.duckdb` (`bronze/` reste la source de vérité locale, pas besoin d'être
régénéré) puis relancer `python ingestion/run_month.py` pour rejouer tout l'historique depuis
bronze jusqu'à l'état final.

`bronze/` et `warehouse.duckdb` sont exclus par `.gitignore` : tout se régénère en relançant
`run_month.py` depuis un clone propre du repo.
