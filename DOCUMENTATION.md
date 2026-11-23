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

### Non couvert à ce stade

- Un échec **au milieu** de la transaction (après son ouverture) n'a pas été provoqué
  artificiellement dans les tests : la validation de schéma et le garde-fou de volume, les
  principales causes d'échec attendues, se produisent avant toute écriture. L'atomicité de la
  transaction elle-même repose sur les garanties ACID standard de DuckDB plutôt que sur un test
  dédié.

## 8. Diagramme du modèle (Mermaid erDiagram)

À compléter.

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
- **Durée de vol sans fuseau horaire** (`flights.departure_time`/`arrival_time`) : limite déjà
  identifiée, pertinente pour le calcul fait en gold (§ 5, à compléter).
- **Avertissements `bookings` non persistés.** Comme pour le watermark, les avertissements
  (`airport_id` incohérent, référence à une dimension désactivée, etc.) ne sont journalisés que
  sur la sortie standard, pas dans une table dédiée — un rejeu tardif qui en produit (cf. § 7)
  n'en garde aucune trace consultable après coup.
- **Contrôle de devise dépendant de l'ordre d'initialisation.** `_check_currency_known` suppose
  `dim_currency` déjà créée (par `sql/init/dim_currency.sql`, exécuté par `run_month.py` avant
  toute ingestion) : appeler `ingest_bookings.ingest_silver` de façon isolée, avant cette
  initialisation, échoue avec une erreur DuckDB (table absente) plutôt qu'un message applicatif
  dédié — acceptable puisque `run_month.py` garantit toujours cet ordre.
- Le modèle en étoile (gold, pour les 4 entités) reste à implémenter.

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
