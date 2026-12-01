CREATE TABLE IF NOT EXISTS hrkv_backup_values (
    dataset_id BINARY(16) NOT NULL,
    key_digest BINARY(32) NOT NULL,
    object_version BIGINT UNSIGNED NOT NULL,
    value_sha256 BINARY(32) NOT NULL,
    value_payload LONGBLOB NOT NULL,
    PRIMARY KEY (dataset_id, key_digest, object_version)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS hrkv_backup_metadata (
    dataset_id BINARY(16) NOT NULL,
    kind VARCHAR(16) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    item_key VARCHAR(192) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    object_version BIGINT UNSIGNED NOT NULL,
    revision BIGINT UNSIGNED NOT NULL,
    metadata JSON NOT NULL,
    PRIMARY KEY (dataset_id, kind, item_key)
) ENGINE=InnoDB;
