CREATE DATABASE IF NOT EXISTS railway_db;

USE railway_db;

CREATE TABLE IF NOT EXISTS railway_services (
    stop_id BIGINT NOT NULL,
    service_id BIGINT NOT NULL,
    service_date DATE NOT NULL,
    service_type VARCHAR(50),
    station_code VARCHAR(20),

    PRIMARY KEY (stop_id)
);
