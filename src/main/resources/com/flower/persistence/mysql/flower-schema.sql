-- flower-persistence-mysql's table. {flow} is replaced with the configured name (FlowStoreTables).
CREATE TABLE IF NOT EXISTS {flow} (
  -- The Flow's key in the database; in the cluster also its F-Locker resource id. Never reused: don't reset the
  -- AUTO_INCREMENT counter (TRUNCATE, ALTER TABLE ... AUTO_INCREMENT).
  flow_key        BIGINT       NOT NULL AUTO_INCREMENT PRIMARY KEY,
  -- The canonical FlowerId string. ASCII, so 1024 characters stay within InnoDB's 3072-byte index limit.
  flow_id         VARCHAR(1024) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
  -- Reserved for child Flows; NULL until then
  parent_flow_key BIGINT       NULL,
  flow_type_name  VARCHAR(255) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL,
  -- FlowStatus: SUBMITTED (stored, never started), RUNNING, FINISHED, FAILED. Not an ENUM, so adding a value needs no table rebuild.
  `status`        VARCHAR(16)  CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
  `version`       BIGINT       NOT NULL,
  -- Checkpoint name; NULL for SUBMITTED Flows, and records written by fail()
  `at`            VARCHAR(32)  CHARACTER SET ascii COLLATE ascii_bin NULL,
  -- When the checkpoint's Transition is due, UTC, for checkpoints with one; when a SUBMITTED Flow is due to start
  execute_at      DATETIME(3)  NULL,
  -- The serialized checkpoint; for a SUBMITTED Flow, its serialized initial state
  `checkpoint`    MEDIUMBLOB   NULL,
  failure         TEXT CHARACTER SET utf8mb4 NULL,
  -- UTC
  created_at      DATETIME(3)  NOT NULL,
  updated_at      DATETIME(3)  NOT NULL,
  UNIQUE KEY uk_flow_id (flow_id),
  KEY idx_status_type_due (`status`, flow_type_name, execute_at),
  FOREIGN KEY (parent_flow_key) REFERENCES {flow} (flow_key)
) ENGINE = InnoDB;
