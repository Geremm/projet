-- Requêtes analytiques HiveQL — Projet DORA
USE ${hivevar:HIVE_DB};

-- 1. Volume d'événements par jour (top 15 derniers jours)
SELECT
  event_date,
  SUM(event_count) AS total_events,
  SUM(error_count) AS total_errors
FROM processed_daily_app_metrics
GROUP BY event_date
ORDER BY event_date DESC
LIMIT 15;

-- 2. Applications les plus en erreur (en production)
SELECT
  app_id,
  app_name,
  app_criticality,
  SUM(event_count) AS total_events,
  SUM(error_count) AS total_errors,
  ROUND(100.0 * SUM(error_count) / SUM(event_count), 2) AS error_rate_pct
FROM processed_daily_app_metrics
WHERE environment = 'prod'
GROUP BY app_id, app_name, app_criticality
ORDER BY error_rate_pct DESC, total_errors DESC;

-- 3. Dépassements de SLA et disponibilité observée vs cible (production)
SELECT
  app_id,
  app_name,
  SUM(sla_breach_count) AS total_sla_breaches,
  ROUND(100.0 * SUM(sla_breach_count) / SUM(event_count), 2) AS sla_breach_pct,
  ROUND(AVG(availability_pct), 2) AS avg_availability_pct,
  MAX(availability_target) AS target_pct
FROM processed_daily_app_metrics
WHERE environment = 'prod'
GROUP BY app_id, app_name
ORDER BY sla_breach_pct DESC;

-- 4. Indicateurs par équipe et budget de run
SELECT
  team_id,
  team_name,
  team_domain,
  SUM(event_count) AS total_events,
  SUM(error_count) AS total_errors,
  SUM(sla_breach_count) AS total_sla_breaches,
  MAX(run_budget) AS annual_run_budget,
  ROUND(AVG(run_cost_per_1k_events), 2) AS avg_cost_per_1k_events
FROM processed_daily_team_metrics
GROUP BY team_id, team_name, team_domain
ORDER BY total_errors DESC;

-- 5. Bilan des incidents DORA et du dernier run d'audit
SELECT
  incident_severity,
  COUNT(*) AS incident_count,
  SUM(CASE WHEN rto_exceeded THEN 1 ELSE 0 END) AS rto_exceeded_count,
  SUM(CASE WHEN change_related THEN 1 ELSE 0 END) AS change_related_count
FROM processed_incidents
GROUP BY incident_severity
ORDER BY incident_count DESC;

SELECT
  application_id,
  status,
  run_date,
  duration_s,
  rows_read,
  rows_valid,
  rows_rejected,
  incident_count
FROM audit_run_summary
ORDER BY started_at DESC
LIMIT 5;

-- 6. Comparaison EXPLAIN : requête filtrée par partition vs non filtrée
-- Requête A : AVEC filtre sur les colonnes de partition (partition pruning)
EXPLAIN
SELECT app_id, COUNT(*) AS error_count
FROM raw_application_logs
WHERE year = '2026' AND month = '01' AND day = '15' AND severity = 'ERROR'
GROUP BY app_id;

-- Requête B : SANS filtre de partition (scan complet de tout l'historique)
EXPLAIN
SELECT app_id, COUNT(*) AS error_count
FROM raw_application_logs
WHERE severity = 'ERROR'
GROUP BY app_id;
