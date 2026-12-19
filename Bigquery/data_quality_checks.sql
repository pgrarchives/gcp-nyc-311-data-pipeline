-- Replace your_project.your_dataset.nyc with your own BigQuery table.
-- Run after loading the transformed data. Review counts; do not mutate data.
SELECT
  COUNT(*) AS row_count,
  COUNTIF(created_date IS NULL) AS missing_created_dates,
  COUNTIF(closed_date IS NULL) AS open_or_missing_closed_dates,
  COUNTIF(closed_date < created_date) AS invalid_resolution_dates,
  COUNTIF(complaint_type IS NULL) AS missing_complaint_types,
  COUNTIF(borough IS NULL) AS missing_boroughs
FROM `your_project.your_dataset.nyc`;

-- Detect repeated records on available business attributes for investigation.
SELECT created_date, closed_date, complaint_type, borough, incident_zip, COUNT(*) AS records
FROM `your_project.your_dataset.nyc`
GROUP BY 1,2,3,4,5
HAVING COUNT(*) > 1
ORDER BY records DESC;
