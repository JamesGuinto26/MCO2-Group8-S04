USE railway_db;

CREATE TABLE IF NOT EXISTS recovery_control (
    id TINYINT NOT NULL PRIMARY KEY,
    phase ENUM('HEALTHY', 'DEGRADED', 'REPLAYING') NOT NULL,
    offline_node ENUM('Hera', 'Artemis', 'Athena') NULL
) ENGINE = InnoDB;

INSERT IGNORE INTO recovery_control (id, phase, offline_node)
VALUES (1, 'HEALTHY', NULL);

CREATE TABLE IF NOT EXISTS recovery_journal (
    sequence_id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT PRIMARY KEY,
    operation_id CHAR(36) NOT NULL,
    stop_id BIGINT NOT NULL,
    target_node ENUM('Hera', 'Artemis', 'Athena') NOT NULL,
    row_data JSON NULL,
    applied_at DATETIME(6) NULL,
    UNIQUE KEY journal_operation_target (operation_id, target_node),
    KEY journal_pending (applied_at, sequence_id),
    KEY journal_stop (stop_id, applied_at)
) ENGINE = InnoDB;

CREATE TABLE IF NOT EXISTS recovery_applied (
    operation_id CHAR(36) NOT NULL PRIMARY KEY
) ENGINE = InnoDB;
