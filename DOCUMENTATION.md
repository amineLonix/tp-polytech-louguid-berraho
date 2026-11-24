# Pipeline en architecture médaillon pour une compagnie aérienne

### Initialisation et exécution 

Une fois le repo cloné, on recommande d'installer les dépendances dans un environnement virtuel (par exemple, avec uv, à la racine du projet : 
`uv init` puis `uv venv` et `uv add -r requirements.txt`).

Pour lancer la pipeline d'ingestion : `uv run ingestion/run_month.py`

### Choix des faits et dimensions

Nous avons choisi de répartir nos tables comme suit :

- Tables de dimension : `airport`, `flight`, `passenger`, `date` et `currency`
- Table de faits : `booking`

En effet, une réservation (booking) est immuable et non susceptible à une modification. Elle représente un fait métier et le grain le plus fin parmi nos données. Les tables de dimension : aéroport, vol, passager sont des données contextuelles et qui pourraient évoluer dans le temps. On ajoute en plus les tables date et devise qui permettent la gestion de ces types de données. 

Pour la mise à jour des tables de dimension, nous effectuons un upsert : insertion si c'est une nouvelle donnée, update si il y a modification d'une donnée existante. De plus, nous avons rajouté un watermark aux données : il note la date de la dernière mise à jour et empêche une potentielle désactivation erronée d'une donnée après ré-ingestion d'une journée passée (par exemple : faire l'ingestion du 05/09 après celle du 30/09). D'autre part, la fonction update_timestamp ne met à jour la date que s'il y a un changement à la donnée et non pas à chaque ingestion. Il n'y a pas de "hard delete", on préserve les données même après leur mise à jour grâce à une colonne is_active.
Pour la table de faits : on effectue un insert au niveau de la couche silver : pas besoin d'upsert puisque chaque réservation est un fait unique.

En termes de limites connues de notre modélisation, nous pouvons relever :

- Le choix d'utiliser un watermark fait que l'on ne peut pas modifier une entrée d'un jour déjà passé; nous devons refaire l'ingestion à partir de l'état initial.
- Il n'existe pas de moyen de gérer les fuseaux horaires des vols/réservations. Tout est en un seul fuseau.
- Pour une utilisation concrète de notre système, il faudrait rajouter un moyen de supprimer définitivement les données d'un passager (Droit à la suppression).

Voici notre diagramme de data modèle :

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
```.