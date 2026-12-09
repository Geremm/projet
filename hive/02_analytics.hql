-- Requête 1 : Compter les événements par type dans raw_data
SELECT event_type, COUNT(*) AS event_count
FROM raw_data
GROUP BY event_type;

-- Requête 2 : Joindre raw_data et reference_data pour enrichissement
SELECT r.column1, r.column2, ref.column2 AS reference_info
FROM raw_data r
JOIN reference_data ref
ON r.column1 = ref.column1;

-- Requête 3 : Calculer des statistiques sur processed_data
SELECT AVG(column2) AS avg_value, MAX(column2) AS max_value, MIN(column2) AS min_value
FROM processed_data;

-- Requête 4 : Filtrer les événements d'audit récents
SELECT *
FROM audit_data
WHERE event_time >= DATE_SUB(CURRENT_DATE, 7);

-- Requête 5 : Compter les événements rejetés dans audit_data
SELECT COUNT(*) AS rejected_events_count
FROM audit_data
WHERE event_type = 'REJECTED';
