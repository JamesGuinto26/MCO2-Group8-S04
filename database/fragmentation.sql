USE railway_db;

-- Artemis - First half of 2023
CREATE OR REPLACE VIEW artemis_fragment AS
SELECT *
FROM railway_services
WHERE service_date >= '2023-01-01'
  AND service_date < '2023-07-01';

-- Athena - Second half of 2023
CREATE OR REPLACE VIEW athena_fragment AS
SELECT *
FROM railway_services
WHERE service_date >= '2023-07-01'
  AND service_date < '2024-01-01';
