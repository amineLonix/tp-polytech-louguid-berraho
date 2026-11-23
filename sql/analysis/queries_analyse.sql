-- Idée de requêtes d'analyse pour valider votre modèle gold.

-- Les requêtes "métier" ne sont pas implémenté pour ne pas
-- donner trop d'indices sur le data modèle attendu. Mais vous
-- êtes libre d'essayer d'implémenter ces requêtes pour valider
-- votre conception.

-- 1. Chiffre d'affaires par mois et par devise
SELECT date_trunc('month', booking_date) AS month, currency, round(sum(amount), 2) AS revenue
FROM fact_booking
GROUP BY 1, 2
ORDER BY 1, 2;

-- 2. Top 10 des compagnies aériennes par chiffre d'affaires
SELECT fl.airline, round(sum(f.amount_eur), 2) AS revenue_eur
FROM fact_booking f
JOIN dim_flight fl ON fl.flight_id = f.flight_id
GROUP BY 1
ORDER BY 2 DESC
LIMIT 10;

-- 3. Répartition des réservations par classe de cabine
SELECT seat_class, count(*) AS nb_bookings
FROM fact_booking
GROUP BY 1
ORDER BY 2 DESC;

-- 4. Volume de réservations par jour de la semaine
SELECT d.day_of_week_name, count(*) AS nb_bookings
FROM fact_booking f
JOIN dim_date d ON d.date_id = f.booking_date
GROUP BY 1, d.day_of_week
ORDER BY d.day_of_week;

-- 5. Top 10 des aéroports de départ générant le plus de réservations
-- (airport_id sur une réservation = origin_airport_id du vol réservé)
SELECT a.airport_name, count(*) AS nb_bookings
FROM fact_booking f
JOIN dim_airport a ON a.airport_id = f.departure_airport_id
GROUP BY 1
ORDER BY 2 DESC
LIMIT 10;

-- 6. Évolution quotidienne du nombre de réservations sur septembre
SELECT booking_date, count(*) AS nb_bookings
FROM fact_booking
WHERE booking_date BETWEEN DATE '2025-09-01' AND DATE '2025-09-30'
GROUP BY 1
ORDER BY 1;

-- 7. Chiffre d'affaires normalisé en EUR
SELECT round(sum(amount_eur), 2) AS revenue_eur
FROM fact_booking;

-- 8. Durée moyenne de vol par compagnie
SELECT fl.airline, round(avg(fl.duration_minutes), 1) AS avg_duration_minutes
FROM dim_flight fl
GROUP BY 1
ORDER BY 2 DESC;

-- 9. Chiffre d'affaires par tranche d'âge de passager
SELECT p.age_bracket, round(sum(f.amount_eur), 2) AS revenue_eur
FROM fact_booking f
JOIN dim_passenger p ON p.passenger_id = f.passenger_id
GROUP BY 1
ORDER BY 1;
