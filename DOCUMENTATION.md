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

### `passengers` : unification EN/FR

Deux sources, deux schémas, une seule table `silver_passengers` (`passenger_id` `PRIMARY KEY`,
colonnes métier unifiées + `source_system` `'EN'`/`'FR'` pour la traçabilité, colonnes techniques
habituelles). Chaque source a sa **propre** validation de schéma (`PASSENGER_EN_COLS` /
`PASSENGER_FR_COLS`) avant toute unification.

- **Renommage** : `id_passager→passenger_id`, `prenom→first_name`, `nom→last_name`,
  `genre→gender`, `nationalite→nationality`, `date_naissance→birth_date`,
  `date_inscription→signup_date` ; `email` est déjà nommée pareil dans les deux sources.
- **Genre, normalisation stricte** : `Male`/`Homme → 'Male'`, `Female`/`Femme → 'Female'` ; toute
  autre valeur fait échouer le job (pas de `ELSE NULL`) — c'est un dictionnaire fermé, pas un
  mapping partiel.
- **Dates, conversion stricte par source** : `pd.to_datetime(..., format=fmt, errors="raise")`
  avec `fmt="%Y-%m-%d"` pour EN et `fmt="%d/%m/%Y"` pour FR — une date qui ne respecte pas le
  format de sa source fait échouer le job (pas de coercition silencieuse vers `NaT`). Le résultat
  est reformaté en ISO (`YYYY-MM-DD`) avant d'être casté en `DATE` côté SQL (même logique que
  `flight_date`/`departure_time`/`arrival_time` sur `flights`).
- **Collision d'identifiants** : les deux sources utilisent des séquences `passenger_id` globales
  disjointes (cf. § 2) ; un `passenger_id` présent dans EN **et** FR le même jour est un signal de
  corruption de la source et fait échouer le job (vérifié explicitement avant l'unification).
- **Snapshot de comparaison** : l'union EN + FR du jour (`pd.concat`), puis exactement le même
  algorithme upsert + désactivation (option (b), watermark, garde-fou de volume, transaction) que
  `flights`, sur `passenger_id`.

### `bookings` : delta immuable → insert idempotent

Contrairement aux trois autres entités, le fichier du jour de `bookings` n'est pas un snapshot
complet mais un **delta** : chaque fichier journalier ne contient que les réservations faites ce
jour-là (vérifié : une seule valeur de `booking_date` par fichier `bookings_<date>.csv`, cf. § 2),
et les réservations déjà vues ne sont jamais corrigées a posteriori par la source. `silver_bookings`
(`booking_id` `PRIMARY KEY`, colonnes du CSV + `amount` recasté en `DECIMAL(10,2)` — un montant
n'est jamais stocké en flottant — + `insert_timestamp`/`update_timestamp`, ce dernier figé à
l'insertion : un fait immuable n'a pas de notion de mise à jour) se charge donc par un simple
`INSERT ... ON CONFLICT (booking_id) DO NOTHING`, après une série de contrôles en lecture seule
(détail au § 7) :

- un `booking_id` déjà présent avec un contenu **identique** est un simple rejeu : l'`INSERT` ne
  fait rien, aucun timestamp ne bouge ;
- un `booking_id` déjà présent avec un contenu **différent** viole le contrat d'immuabilité de la
  source : le job échoue bruyamment (`_check_immutable`), avant toute écriture.

Pas de watermark, pas de désactivation : voir § 6 pour la justification.

## 5. Gold : modèle en étoile, grain, colonnes calculées, agrégation

### Principe de reconstruction

Chaque table gold est **reconstruite en entier** depuis l'état courant du silver
(`CREATE OR REPLACE TABLE ... AS SELECT ...`), sans date en paramètre — contrairement au silver,
le gold ne connaît que "l'état actuel", pas une notion de jour traité. `run_month.py` appelle les
quatre `ingest_gold()` dans l'ordre `airports, flights, passengers, bookings` (`ENTITIES`) à
chaque passage (`init` et chacun des 30 jours) : `dim_flight`, `dim_passenger` et `dim_airport`
sont donc toujours à jour quand `ingest_bookings.ingest_gold()` construit `fact_booking`, qui en
dépend.

Deux garanties transversales :
- **Timestamps techniques déterministes, jamais `now()` en gold.** Les dimensions et le fait
  héritent de `insert_timestamp`/`update_timestamp` du silver (première apparition / dernière
  modification de la ligne **silver** sous-jacente) ; l'agrégat prend `MIN(insert_timestamp)` /
  `MAX(update_timestamp)` de ses lignes `fact_booking` sources. Conséquence directe : reconstruire
  le gold à silver constant produit des tables identiques à l'octet (vérifié, cf. § 7).
- **Transaction par reconstruction.** `dim_flight`, `dim_passenger`, `dim_date` + `fact_booking` +
  `agg_revenue_daily_airline` se reconstruisent chacune dans un `BEGIN`/`COMMIT`/`ROLLBACK`
  explicite, contrôles qualité bloquants compris avant le `COMMIT` : un contrôle qui échoue annule
  toute la reconstruction (DuckDB rollback les `CREATE OR REPLACE TABLE` comme n'importe quelle
  autre instruction, vérifié par test direct), un analyste ne voit donc jamais un état à moitié
  reconstruit. `dim_airport` (fourni, non modifié) reste un simple `SELECT *` sans transaction
  explicite, cohérent avec son statut de modèle de référence.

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

`fact_booking` est le fait central, au grain **une ligne = une réservation** (le plus fin possible
dans ce jeu de données). `dim_airport` y joue un **double rôle** (aéroport de départ et
d'arrivée) : une seule dimension, référencée deux fois par le fait, plutôt que deux dimensions
dupliquées.

### `dim_flight` : durée de vol et vol de nuit

Toutes les colonnes de `silver_flights`, plus deux colonnes calculées :

- `is_overnight` (`BOOLEAN`) = `arrival_time < departure_time` — le vol franchit minuit ;
- `duration_minutes` = `date_diff('minute', departure_time, arrival_time)`, `+ 1 440` (24h) si
  `is_overnight` : en l'absence de date d'arrivée distincte dans la source (seules des heures
  `TIME`, sans fuseau), c'est la seule façon de calculer une durée positive pour un vol de nuit.
  27,2 % des vols actifs ont `arrival_time < departure_time` (cf. exploration) : trop fréquent
  pour être une anomalie, c'est un vol de nuit normal, pas un cas limite à part.

`arrival_time = departure_time` est **bloquant** avant toute reconstruction
(`_check_no_ambiguous_duration`) : la durée serait ambiguë (0 minute ou 24h, impossible à
trancher sans information supplémentaire). Vérifié : 0 cas sur l'ensemble du jeu de données
(`init` + 30 jours) ; le contrôle reste en place pour détecter une dérive future plutôt que de
produire silencieusement une durée fausse.

### `dim_passenger` : âge exact et tranche d'âge, minimisation des PII

Toutes les colonnes de `silver_passengers` **sauf `email`** : les analystes gold n'ont besoin
d'aucune donnée de contact pour les analyses attendues (CA, répartition, durée de vol...) ;
`email` reste disponible en silver pour qui en aurait un besoin opérationnel légitime. C'est la
seule différence de colonnes entre silver et gold sur cette entité (minimisation des données
personnelles).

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
  date "anniversaire de l'année de référence" évite l'écueil d'une naissance un 29 février : cette
  date serait invalide dans une année non bissextile, alors que la comparaison `%m%d` reste
  toujours bien définie. Vérifié sur les cas limites : anniversaire la veille/le jour même/le
  lendemain de la référence (résultats 35/35/34 ans pour une naissance le 29/30/01 septembre-
  octobre face à une référence au 30/09), et naissance un 29 février (3 passagers concernés dans
  le jeu de données, âge correct dans tous les cas).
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

Timestamps techniques : **sentinelle fixe** `TIMESTAMP '1970-01-01 00:00:00'`, pour
`insert_timestamp` et `update_timestamp` des deux. `dim_date` n'a pas de source événementielle —
chaque ligne est régénérée à l'identique à chaque reconstruction, sans notion réelle de
"première apparition" ni de "dernière modification". Réutiliser le timestamp d'une autre entité
(ex. celui des réservations) laisserait croire à un lien causal inexistant ; une sentinelle fixe
reste déterministe (jamais `now()`) tout en signalant explicitement qu'aucun timestamp réel ne
s'applique à cette table.

### `fact_booking` : grain, clés, mesures

Grain : **une ligne = une réservation**. Colonnes :
- `booking_id` ;
- clés étrangères : `passenger_id`, `flight_id`, `departure_airport_id` (repris de
  `silver_bookings.airport_id`), `destination_airport_id` (repris de `dim_flight` : l'aéroport
  d'arrivée est ainsi accessible directement depuis le fait, sans repasser par `flight_id` —
  `dim_airport` à double rôle), `booking_date` et `flight_date` (tous deux vers `dim_date`) ;
- dimensions dégénérées : `seat_class`, `booking_channel` (pas d'attribut propre justifiant une
  dimension séparée) ;
- mesures : `currency`, `amount`, `amount_eur` (`DECIMAL(12,2)`) = `ROUND(amount *
  dim_currency.rate_to_eur, 2)`, `passenger_age_at_flight` (même formule d'âge exact que
  `dim_passenger.age`, mais référencée à `flight_date` — propre à chaque réservation — plutôt
  qu'au watermark passengers, pertinent puisque `flight_date` varie d'une réservation à l'autre) ;
- `insert_timestamp`/`update_timestamp` hérités de `silver_bookings`.

Construit par `LEFT JOIN` (jamais `JOIN`) vers `dim_flight`, `dim_passenger` et `dim_currency` :
si une jointure perdait une ligne par erreur, un `INNER JOIN` la ferait disparaître
silencieusement (le `count(*)` baisserait sans message), alors qu'un `LEFT JOIN` la fait
apparaître avec des colonnes NULL, détectée explicitement par `_check_fact_integrity` juste après
(cf. § 7) plutôt que découverte au hasard d'une analyse ultérieure.

### `agg_revenue_daily_airline` : agrégat CA par jour et par compagnie

Grain : (`booking_date`, `airline`). Colonnes : `nb_bookings`, `revenue_eur`
(`ROUND(SUM(amount_eur), 2)`), `avg_amount_eur` (`ROUND(AVG(amount_eur), 2)`), timestamps
techniques (`MIN(insert_timestamp)`/`MAX(update_timestamp)` des lignes `fact_booking` du groupe).

**Choix de `booking_date` plutôt que `flight_date`** : la question posée (CA par jour et par
compagnie, cf. README/CLAUDE.md) relève du pilotage commercial — combien de revenu a été généré
tel jour — qui se mesure au moment où la vente est **enregistrée**, pas où le service est
**rendu**. Une réservation faite le 5 septembre pour un vol le 20 septembre contribue au CA du 5,
pas du 20 : c'est la date à laquelle l'entreprise peut effectivement constater la rentrée
d'argent. L'alternative par `flight_date` répondrait à une question différente, tout aussi
légitime (quelle charge de revenu opérationnel tel jour de vol représente-t-il, utile par exemple
pour du *yield management*), mais n'est pas celle retenue ici.

Construite à la fin de `ingest_bookings.ingest_gold`, juste après `fact_booking` : `run_month.py`
appelle les `ingest_gold` dans l'ordre `airports, flights, passengers, bookings` (jamais modifié,
cf. § Décisions actées de `CLAUDE.md`), donc le fait et les dimensions dont l'agrégat dépend
(`dim_flight`, pour l'`airline`) sont déjà à jour à ce moment-là — aucune raison d'en faire une
étape séparée après la boucle quotidienne.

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

### Watermark : rend la comparaison « snapshot vs état courant » sûre face à l'ordre de rejeu

La stratégie compare le snapshot du jour à l'état **courant** du silver plutôt qu'au fichier de la
veille (plus robuste à un replay isolé du jour déjà traité), mais une étape précédente a montré
que ce choix a une contrepartie : un snapshot plus ancien que l'état courant ne contient pas les
clés apparues depuis, qui se retrouvent désactivées à tort. Corrigé par une table
`pipeline_watermark(entity PRIMARY KEY, last_snapshot_date, insert_timestamp, update_timestamp)`
(`common.py`) qui mémorise, par entité (`airports`, `flights`, `passengers`), la date du dernier
snapshot effectivement appliqué :

- `snapshot_date > watermark` → traitement normal, puis le watermark avance à `snapshot_date` ;
- `snapshot_date == watermark` → traitement normal (upsert + désactivation déjà idempotents) ;
- `snapshot_date < watermark` → **le job n'ouvre même pas le fichier bronze** : avertissement
  explicite (entité, jour demandé, watermark actuel) sur la sortie standard, **aucune écriture**,
  retour normal de la fonction (pas d'exception) — pour que `run_month.py` continue sur les jours
  suivants sans s'interrompre.
- L'avancée du watermark se fait dans la **même transaction** que le chargement du jour : en cas
  de `ROLLBACK`, le watermark ne bouge pas non plus — pas de désynchronisation entre "ce qui a été
  chargé" et "ce que le pipeline croit avoir chargé".
- Le watermark lui-même suit l'option (b) (`IS DISTINCT FROM` sur `last_snapshot_date`) : rejouer
  le jour déjà au watermark ne touche pas son `update_timestamp`.

**Effet mesuré** (sur les trois mêmes scénarios qu'à l'étape précédente, désormais avec watermark) :
- Rejouer le dernier jour traité, seul : identique à l'octet (inchangé).
- Rejouer `init` + 30 jours dans l'ordre sur l'entrepôt déjà au 30/09 : **désormais identique à
  l'octet, `update_timestamp` compris**, sur les trois tables (`airports`, `flights`,
  `passengers`) — les 30 jours antérieurs au watermark sont ignorés avec avertissement (90
  avertissements observés = 30 jours × 3 entités), seul le dernier jour est effectivement rejoué
  (idempotent). La limite documentée à l'étape précédente a disparu.
- Rejouer un jour ancien après des jours plus récents (05/09 après le 30/09) : **désormais un
  no-op strict** (empreinte identique à l'octet) — un avertissement est émis, rien n'est écrit.
  Testé directement sur `warehouse.duckdb` (plus besoin d'une copie de sécurité : c'est désormais
  sans risque par construction).

### Procédure de backfill pour corriger un jour antérieur au watermark

Le watermark bloque délibérément toute réécriture d'un jour déjà dépassé — il n'existe pas de
mécanisme pour "rouvrir" un jour ancien sans perturber les jours plus récents déjà appliqués.
Pour corriger une erreur détectée sur un jour antérieur au watermark (ex. un mauvais fichier
source livré le 05/09, découvert après coup) : **supprimer `warehouse.duckdb` et rejouer depuis
`bronze/`**, qui conserve tous les CSV bruts tels que téléchargés. C'est la raison d'être de la
couche bronze : elle rend tout l'historique rejouable depuis zéro, donc une correction ancienne
n'exige jamais de logique de correction incrémentale — seulement un replay complet, plus coûteux
mais toujours correct. Un correctif ciblé (patcher uniquement le jour fautif en place) n'est pas
supporté par ce modèle et n'a pas été implémenté.

### `bookings` : pourquoi ni watermark ni désactivation

Le watermark et la désactivation (cf. ci-dessus) résolvent tous les deux un problème propre aux
**snapshots complets** : la comparaison au snapshot du jour vs l'état courant du silver dépend de
l'ordre dans lequel les jours sont appliqués (un snapshot plus ancien ne contient pas les clés
apparues depuis, qui se retrouveraient désactivées à tort si rien ne l'empêchait). `bookings` n'a
ni l'un ni l'autre problème, par construction du dataset (cf. § 2, « Intégrité des `bookings` ») :

- c'est un **delta**, pas un snapshot : chaque jour n'apporte que ses propres clés, jamais une vue
  d'ensemble à comparer à un état antérieur — il n'y a donc rien dont l'ordre de rejeu puisse
  fausser la comparaison ;
- la source garantit l'**immuabilité** des réservations déjà émises (jamais corrigées a
  posteriori) : une clé absente d'un snapshot donné n'est jamais synonyme de suppression, donc
  aucune notion de désactivation ne s'applique à `bookings`.

Un `INSERT ... ON CONFLICT DO NOTHING` sur `booking_id` est donc, par construction, **insensible à
l'ordre de rejeu** : traiter le 5 septembre après le 30 septembre (ou l'inverse) produit le même
état final, contrairement à `airports`/`flights`/`passengers` où l'ordre doit être protégé par le
watermark. Vérifié par exécution (cf. § 7, recette silver) : rejouer le 05/09 après avoir déjà
traité l'ensemble du mois jusqu'au 30/09 est un no-op strict sur les données (empreinte SHA-256
identique), au prix éventuel d'un avertissement « rejeu tardif » sur les contrôles qui dépendent
d'autres dimensions (cf. § 7) — jamais d'une écriture.

### Horodatage

`insert_timestamp`/`update_timestamp` = heure réelle d'exécution (`now()`, stable pour l'ensemble
d'une requête SQL DuckDB — vérifié). `deleted_date` = date logique du snapshot traité, jamais
`now()`/`today()` : condition de l'idempotence et du backfill. Sur `silver_bookings`,
`update_timestamp` est fixé à `insert_timestamp` dès l'insertion et ne bouge plus jamais : un fait
immuable n'a pas de notion de mise à jour (`deleted_date` n'existe d'ailleurs pas sur cette table,
cf. § 4).

## 7. Qualité des données et contrôles

### Contrôles en place (airports, flights, passengers)

- **Dérive de schéma** : `validate_columns` compare les colonnes du snapshot à une liste explicite
  avant toute écriture — colonne manquante ou en trop ⇒ `ValueError`, rien n'est chargé. Pour
  `passengers`, EN et FR ont chacune leur propre liste de colonnes attendues (vérifié : un CSV
  `airports` auquel il manque `country` lève l'exception et ne crée même pas le fichier
  `warehouse.duckdb` s'il n'existait pas encore).
- **Conversions de type qui échouent bruyamment** : `flight_date`/`departure_time`/`arrival_time`
  (`flights`) et `birth_date`/`signup_date` (`passengers`) sont converties en mode strict — `CAST`
  côté SQL pour `flights` (jamais `TRY_CAST`), `pd.to_datetime(..., format=fmt, errors="raise")`
  avec un format explicite **par source** pour `passengers` — une valeur non convertible fait
  échouer tout le chargement du jour plutôt que de produire un `NULL` silencieux (vérifié : une
  date FR au format ISO au lieu de `DD/MM/YYYY` lève l'exception).
- **Valeurs catégorielles fermées** : le genre (`passengers`) est normalisé via un dictionnaire
  fermé (`Male`/`Homme → 'Male'`, `Female`/`Femme → 'Female'`) ; toute autre valeur fait échouer
  le job (vérifié : `'Other'` lève l'exception, aucune ligne écrite).
- **Cohérence inter-sources** : un `passenger_id` présent à la fois dans `passengers_en` et
  `passengers_fr` le même jour fait échouer le job (vérifié) — les deux sources ont des séquences
  d'identifiants globales censées être disjointes.
- **Garde-fou de volume** (`common.check_deactivation_ratio`, mutualisé) : avant d'appliquer un
  snapshot, si la proportion de lignes actuellement actives qui seraient désactivées dépasse
  `MAX_DEACTIVATION_RATIO = 20 %`, le job échoue sans rien écrire. Seuil choisi par rapport au
  pire cas observé sur l'exploration (très inférieur à 20 % sur un seul jour, toutes entités
  confondues) : large marge pour le trafic normal, mais bloque un fichier vide ou quasi vide (qui
  désactiverait la quasi-totalité des lignes actives). Vérifié : un snapshot FR réduit à l'en-tête
  (0 ligne) après un jour normal (1 passager FR actif) désactiverait 100 % des FR actifs → rejeté,
  aucune ligne modifiée.
- **Unicité des clés** : `airport_id`/`flight_id`/`passenger_id` sont `PRIMARY KEY` sur les tables
  silver.
- **Atomicité** : upsert + désactivation + avancée du watermark d'un jour dans une transaction
  explicite (`BEGIN`/`COMMIT`/`ROLLBACK`) — pas d'état partiel si une étape échoue.
- **Watermark** (cf. § 6) : un jour antérieur au dernier traité est ignoré avec avertissement,
  jamais appliqué à l'état courant.
- **Recette chiffrée au 30/09**, vérifiée par exécution complète (`init` + 30 jours) : `airports`
  81/0 inactive ; `flights` 714/18 inactives ; `passengers_en` 1 124/5 inactives ; `passengers_fr`
  1 097/2 inactives. Les `deleted_date` et les modifications ont été recalculés indépendamment par
  diff jour-à-jour des CSV bronze (sans repasser par le pipeline) : 0 divergence. Détail des
  modifications, pipeline vs diff CSV (l'écart s'explique entièrement par les désactivations, qui
  touchent elles aussi `update_timestamp`) :

  | Entité | Modifications métier (diff CSV) | Désactivations | `update_timestamp > insert_timestamp` (pipeline) |
  |---|---|---|---|
  | `flights` | 21 | 18 | 39 |
  | `passengers_en` | 6 (email) | 5 | 11 |
  | `passengers_fr` | 5 (2 nom + 3 nationalité) | 2 | 7 |

- **Idempotence et ordre de rejeu** : voir § 6 (empreinte avant/après replay, watermark, cas de
  réactivation synthétique, cas de rejeu désordonné).

### Contrôles en place (bookings) : bloquants vs avertissements

Les contrôles sur `bookings` se répartissent en deux familles, pour une raison précise : certains
portent sur le fichier lui-même (toujours vérifiables sans ambiguïté), d'autres sur sa cohérence
avec l'état **courant** d'autres dimensions (`silver_flights`, `silver_passengers`,
`silver_airports`) — un état qui peut légitimement avoir changé depuis la réservation (vol modifié
ou désactivé après coup). Faire échouer le job sur cette deuxième famille rendrait un rejeu tardif
(ou un simple rejeu hors ordre, cf. § 6) faussement bloquant pour des données parfaitement valides
au moment de la réservation.

**Bloquants** (lecture seule, exécutés avant toute écriture — rien n'est chargé si l'un échoue) :

- fichier vide (`_check_not_empty`) ;
- `booking_date` incohérente avec le fichier : hors du jour traité pour un fichier journalier,
  hors août 2025 pour `init` (`_check_booking_dates`) ;
- `amount <= 0` (`_check_amount_positive`) ;
- devise absente de `dim_currency` (`_check_currency_known`) — `amount_eur` serait incalculable en
  gold ;
- `passenger_id`/`flight_id`/`airport_id` absent du silver correspondant, actif ou non
  (`_check_foreign_keys`, via `common.fetch_id_status`) — une réservation peut légitimement
  pointer vers un vol désactivé depuis, mais pas vers un id qui n'a jamais existé ;
- `booking_id` déjà connu avec un contenu différent (`_check_immutable`) — violation du contrat
  d'immuabilité de la source.

**Avertissements** (comptés et affichés via `common.warn`, jamais bloquants —
`_warn_soft_checks`) :

- `airport_id` différent de l'`origin_airport_id` du vol réservé ;
- `booking_date` postérieure au `flight_date` du vol réservé ;
- référence à une dimension (passager, vol ou aéroport) désactivée ;
- `seat_class`/`booking_channel` hors des valeurs observées en exploration — des catégories
  constatées empiriquement, pas un dictionnaire fermé documenté par le dataset (à la différence du
  genre des passagers, qui reste un contrôle bloquant).

**Recette silver complète, vérifiée par exécution** (script temporaire hors repo, entrepôt vide,
`init` + 30 jours, 4 entités, dans l'ordre bronze puis silver de `run_month.py`) :

- **Comptages au 30/09**, identiques aux chiffres de référence (§ Décisions actées de
  `CLAUDE.md`) : `airports` 81/0 inactive ; `flights` 714/18 inactives ; `passengers_en` 1 124/5
  inactives ; `passengers_fr` 1 097/2 inactives ; `bookings` 38 930 lignes (480 pour `init`, puis
  exactement le nombre de lignes du fichier bronze de chaque jour, 0 doublon).
- **0 avertissement** `bookings` pendant tout le rejeu chronologique normal (`init` + 30 jours) :
  conforme aux invariants du dataset (§ 2).
- **Idempotence stricte, empreinte SHA-256** sur les 5 tables (4 silver + `pipeline_watermark`,
  colonnes techniques comprises) :
  - rejeu du seul dernier jour (30/09) : empreinte identique, 0 avertissement ;
  - rejeu complet `init` + 30 jours une seconde fois sur l'entrepôt déjà à l'état final : empreinte
    finale identique à l'empreinte de référence (idempotence de bout en bout vérifiée) — 119
    avertissements apparaissent pendant ce second passage (90 avertissements watermark attendus
    pour `airports`/`flights`/`passengers`, cf. § 6, + 29 avertissements `bookings` de type « rejeu
    tardif » : les tables de dimension sont déjà à leur état du 30/09 quand on revérifie les
    réservations d'un jour antérieur, ce qui est exactement le scénario que les avertissements
    (plutôt que des erreurs bloquantes) sont censés absorber sans jamais rien modifier) ;
  - rejeu désordonné de `bookings` seul (05/09 après le 30/09, cf. § 6) : empreinte identique
    (aucune écriture), 1 avertissement « rejeu tardif » du même type.
- **Tests synthétiques** (entrepôt et bronze temporaires, dimensions minimales) : `booking_id`
  identique avec un montant différent, devise `JPY`, `flight_id` inexistant, fichier vide,
  `booking_date` d'un autre jour que le fichier — les 6 cas (y compris la réservation de référence
  valide) se comportent comme attendu : `ValueError` explicite et `count(*)` inchangé sur
  `silver_bookings` pour les 5 cas invalides, écriture réussie pour le seul cas valide.

### Contrôles en place (gold) : bloquants, à la fin de chaque `ingest_gold` concerné

Chaque contrôle s'exécute **dans la même transaction** que la reconstruction qu'il vérifie,
avant le `COMMIT` : un échec annule toute la reconstruction (cf. § 5).

**`ingest_flights.ingest_gold` (`dim_flight`)** :
- avant construction : 0 vol avec `arrival_time = departure_time` (`_check_no_ambiguous_duration`,
  cf. § 5) ;
- après construction : `duration_minutes` strictement positif (`_check_duration_quality`,
  défensif — déjà garanti par construction, vérifie que la garantie tient réellement) ; affiche
  min/max/médiane (60/780/413 minutes sur l'état `init`, stable ensuite) ; avertissement (non
  bloquant) si des vols sortent de `[Q1 − 1,5×IQR ; Q3 + 1,5×IQR]` (règle du boxplot) — 0 vol hors
  bornes sur l'ensemble du jeu de données (durées bornées par construction, entre 60 et 780
  minutes).

**`ingest_passengers.ingest_gold` (`dim_passenger`)** :
- avant construction : `pipeline_watermark` contient une entrée `passengers` (`_age_reference_date`,
  sinon échec bruyant) ;
- après construction : 0 ligne avec `age_bracket` NULL (`_check_age_bracket_quality`) ; affiche la
  distribution par tranche à chaque reconstruction.

**`ingest_bookings.ingest_gold` (`dim_date`, `fact_booking`, `agg_revenue_daily_airline`)** :
- `fact_booking` compte exactement autant de lignes que `silver_bookings` (`_check_fact_integrity`)
  — aucune ligne perdue ni dupliquée par les `LEFT JOIN` vers `dim_flight`/`dim_passenger`/
  `dim_currency` ;
- chaque clé étrangère du fait (`passenger_id`, `flight_id`, `departure_airport_id`,
  `destination_airport_id`, `booking_date`, `flight_date`) trouve sa ligne dans la dimension
  correspondante (même fonction) ;
- `amount_eur` n'est jamais NULL, nul ou négatif (`_check_amount_eur`) ;
- `SUM(nb_bookings)` et `SUM(revenue_eur)` de `agg_revenue_daily_airline` égalent respectivement
  le nombre de lignes et `SUM(amount_eur)` de `fact_booking` (`_check_agg_matches_fact`) —
  l'agrégat ne doit ni perdre ni dupliquer de réservations.

**Recette gold complète, vérifiée par exécution** (entrepôt vide, `init` + 30 jours, 4 entités,
avec `run_month.py`, le vrai script) :
- exécution de bout en bout en **45 secondes**, 0 erreur, 0 avertissement gold (aucun contrôle
  bloquant déclenché, aucun vol hors bornes IQR) ;
- comptages finaux : `dim_airport` 81, `dim_flight` 714, `dim_passenger` 2 221, `dim_date` 73,
  `fact_booking` 38 930 (= `silver_bookings`), `agg_revenue_daily_airline` 925 lignes ;
- **idempotence** : second passage complet sur l'entrepôt déjà au 30/09 → 119 avertissements
  (90 watermark + 29 rejeu tardif `bookings`, identiques à la recette silver de l'étape
  précédente) et empreintes SHA-256 **identiques à l'octet** sur les 12 tables (4 silver +
  `pipeline_watermark` + `dim_currency` + 6 gold), timestamps techniques compris ;
- les 9 requêtes de `sql/analysis/queries_analyse.sql` exécutées sur le modèle gold donnent des
  résultats cohérents (CA total 13 816 123,96 EUR sur `init` + septembre ; répartition des
  réservations Economy > Premium Economy > Business > First ; durée moyenne de vol 400 à 470 min
  selon la compagnie ; CA croissant avec la tranche d'âge), aucun résultat suspect.

### Non couvert à ce stade

- Un échec **au milieu** de la transaction (après son ouverture) n'a pas été provoqué
  artificiellement dans les tests : la validation de schéma et le garde-fou de volume, les
  principales causes d'échec attendues, se produisent avant toute écriture. L'atomicité de la
  transaction elle-même repose sur les garanties ACID standard de DuckDB plutôt que sur un test
  dédié.

## 8. Diagramme du modèle (Mermaid erDiagram)

Première version (modèle gold) ; sera affinée à l'étape 6 (notamment avec le détail des
relations de `agg_revenue_daily_airline`, qui est un agrégat dérivé et non une table liée par
clé étrangère au sens strict).

```mermaid
erDiagram
    dim_airport {
        varchar airport_id PK
        varchar iata_code
        varchar airport_name
        varchar city
        varchar country
        boolean is_active
        date deleted_date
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
        boolean is_overnight
        integer duration_minutes
        boolean is_active
        date deleted_date
    }
    dim_passenger {
        varchar passenger_id PK
        varchar first_name
        varchar last_name
        varchar gender
        varchar nationality
        date birth_date
        date signup_date
        varchar source_system
        integer age
        varchar age_bracket
        date age_reference_date
        boolean is_active
        date deleted_date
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
        varchar seat_class
        varchar booking_channel
        varchar currency
        decimal amount
        decimal amount_eur
        integer passenger_age_at_flight
    }
    agg_revenue_daily_airline {
        date booking_date
        varchar airline
        integer nb_bookings
        decimal revenue_eur
        decimal avg_amount_eur
    }

    dim_passenger ||--o{ fact_booking : "passenger_id"
    dim_flight ||--o{ fact_booking : "flight_id"
    dim_airport ||--o{ fact_booking : "departure_airport_id"
    dim_airport ||--o{ fact_booking : "destination_airport_id"
    dim_date ||--o{ fact_booking : "booking_date"
    dim_date ||--o{ fact_booking : "flight_date"
    dim_currency ||--o{ fact_booking : "currency"
    fact_booking }o--|| agg_revenue_daily_airline : "agrege par booking_date + airline"
```

## 9. Limites connues

- **Backfill = replay complet, pas de correction incrémentale.** Le watermark empêche toute
  réécriture d'un jour antérieur au dernier traité (cf. § 6). Corriger un jour ancien exige de
  supprimer `warehouse.duckdb` et de rejouer tout l'historique depuis `bronze/` : correct mais
  coûteux en temps de calcul si l'historique grandit beaucoup. Un mécanisme de correction ciblée
  (ex. SCD2 avec ré-dérivation partielle) n'a pas été implémenté.
- **Pas de piste d'audit persistée pour les jours ignorés par le watermark.** Un rejeu refusé
  (jour antérieur) n'est journalisé que sur la sortie standard (`WARNING`), pas dans une table de
  log dédiée — acceptable pour ce TP, mais à surveiller en production si `run_month.py` tourne de
  façon non interactive.
- **Durée de vol sans fuseau horaire** (`flights.departure_time`/`arrival_time`) : la source ne
  fournit que des heures locales (`TIME`), sans fuseau ni date d'arrivée distincte. `duration_minutes`
  (§ 5) suppose implicitement que le vol se déroule dans un seul fuseau ou que les heures sont déjà
  ramenées à une référence commune — hypothèse raisonnable faute d'information supplémentaire,
  mais non vérifiable avec les colonnes disponibles. Un vol transcontinental avec un changement de
  fuseau notable pourrait donc afficher une durée légèrement fausse si les heures sources ne sont
  pas déjà normalisées par le système amont.
- **Avertissements `bookings` non persistés.** Comme pour le watermark, les avertissements
  (`airport_id` incohérent, référence à une dimension désactivée, etc.) ne sont journalisés que
  sur la sortie standard, pas dans une table dédiée — un rejeu tardif qui en produit (cf. § 7)
  n'en garde aucune trace consultable après coup.
- **Contrôle de devise dépendant de l'ordre d'initialisation.** `_check_currency_known` suppose
  `dim_currency` déjà créée (par `sql/init/dim_currency.sql`, exécuté par `run_month.py` avant
  toute ingestion) : appeler `ingest_bookings.ingest_silver` de façon isolée, avant cette
  initialisation, échoue avec une erreur DuckDB (table absente) plutôt qu'un message applicatif
  dédié — acceptable puisque `run_month.py` garantit toujours cet ordre.
- **Dimensions en SCD Type 1, pas d'historique.** `dim_flight`, `dim_passenger` et `dim_airport`
  ne conservent que la valeur **courante** de chaque ligne (écrasement à chaque changement détecté
  en silver). Un vol réservé dont l'horaire ou l'avion change après coup apparaît, dans
  `fact_booking`, avec les valeurs **actuelles** du vol (via `dim_flight`), pas celles en vigueur
  au moment de la réservation — `duration_minutes` d'une réservation ancienne peut donc refléter
  un horaire différent de celui réellement vécu par le passager. C'est précisément l'objet du
  bonus SCD2 (historisation avec `valid_from`/`valid_to`), non implémenté à ce stade.
- **Date de référence de l'âge, dépendante du watermark `passengers`.** `age`/`age_bracket` dans
  `dim_passenger` sont calculés par rapport à `pipeline_watermark.passengers.last_snapshot_date`,
  pas à la date du jour. Si la couche silver `passengers` était en retard sur `flights`/`bookings`
  (ex. après un échec partiel non rejoué), `age`/`age_bracket` refléteraient un âge légèrement
  périmé par rapport aux réservations les plus récentes du fait — comportement voulu
  (déterminisme, cf. § 5) mais à garder en tête en cas d'incident d'ingestion prolongé.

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
