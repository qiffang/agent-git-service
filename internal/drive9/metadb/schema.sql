-- Offline DDL for new workspaces only. Admission never initializes missing gates.
CREATE TABLE perm_gates (
 tenant_id VARBINARY(255) NOT NULL, fs_id VARBINARY(255) NOT NULL,
 shard TINYINT UNSIGNED NOT NULL, auth_epoch BIGINT NOT NULL,
 fs_deleted BOOLEAN NOT NULL, fs_generation BIGINT NOT NULL,
 PRIMARY KEY (tenant_id,fs_id,shard)
);
CREATE TABLE ags_epoch_changes (
 tenant_id VARBINARY(255) NOT NULL, fs_id VARBINARY(255) NOT NULL,
 change_id VARBINARY(255) NOT NULL, auth_epoch BIGINT NOT NULL,
 fs_deleted BOOLEAN NOT NULL, fs_generation BIGINT NOT NULL,
 requested_delete BOOLEAN NOT NULL, init_generation BIGINT NOT NULL,
 PRIMARY KEY (tenant_id,fs_id,change_id)
);
CREATE TABLE ags_sessions (
 tenant_id VARBINARY(255) NOT NULL, fs_id VARBINARY(255) NOT NULL,
 session_id BINARY(64) NOT NULL, fs_generation BIGINT NOT NULL,
 op_id VARBINARY(255) NOT NULL, expires_ms BIGINT NOT NULL,
 user_id BIGINT NOT NULL, auth_epoch BIGINT NOT NULL,
 subject_type VARBINARY(32) NOT NULL, subject_id VARBINARY(2048) NOT NULL,
 grant_digest BINARY(32) NOT NULL,
 PRIMARY KEY (tenant_id,fs_id,session_id),
 KEY by_expiry (tenant_id,fs_id,expires_ms,session_id)
);
CREATE TABLE ags_subjects (
 tenant_id VARBINARY(255) NOT NULL, fs_id VARBINARY(255) NOT NULL,
 subject_type VARBINARY(32) NOT NULL, subject_id VARBINARY(2048) NOT NULL,
 user_id BIGINT NOT NULL, fs_generation BIGINT NOT NULL,
 PRIMARY KEY (tenant_id,fs_id,subject_type,subject_id)
);
CREATE TABLE ags_initializations (
 tenant_id VARBINARY(255) NOT NULL, fs_id VARBINARY(255) NOT NULL,
 fs_generation BIGINT NOT NULL, init_generation BIGINT NOT NULL,
 PRIMARY KEY (tenant_id,fs_id)
);
CREATE TABLE id_sequences (
 tenant_id VARBINARY(255) NOT NULL, fs_id VARBINARY(255) NOT NULL,
 kind VARBINARY(32) NOT NULL, next_id BIGINT NOT NULL,
 PRIMARY KEY (tenant_id,fs_id,kind)
);
CREATE TABLE outbox_wakeup (
 tenant_id VARBINARY(255) NOT NULL, fs_id VARBINARY(255) NOT NULL,
 bucket TINYINT UNSIGNED NOT NULL, has_pending BOOLEAN NOT NULL, next_due BIGINT NOT NULL,
 PRIMARY KEY (bucket,tenant_id,fs_id),
 KEY due (bucket,has_pending,next_due,tenant_id,fs_id)
);
CREATE TABLE ags_owner_spaces (
 tenant_id VARBINARY(255) NOT NULL, fs_id VARBINARY(255) NOT NULL,
 space_id VARBINARY(255) NOT NULL, fs_generation BIGINT NOT NULL,
 user_id BIGINT NOT NULL, enabled BOOLEAN NOT NULL,
 PRIMARY KEY (tenant_id,fs_id,space_id)
);
CREATE TABLE ags_repo_reservations (
 tenant_id VARBINARY(255) NOT NULL, fs_id VARBINARY(255) NOT NULL,
 space_id VARBINARY(255) NOT NULL, repo_name VARBINARY(63) NOT NULL,
 fs_generation BIGINT NOT NULL, repo_id BIGINT NOT NULL,
 creation_op VARBINARY(128) NOT NULL, ready BOOLEAN NOT NULL,
 PRIMARY KEY (tenant_id,fs_id,space_id,repo_name),
 UNIQUE KEY by_repo (tenant_id,fs_id,repo_id),
 UNIQUE KEY by_creation (tenant_id,fs_id,creation_op)
);
CREATE TABLE users (
 tenant_id VARBINARY(255) NOT NULL, fs_id VARBINARY(255) NOT NULL,
 id BIGINT NOT NULL, type VARBINARY(32) NOT NULL, login VARBINARY(261) NOT NULL,
 PRIMARY KEY (tenant_id,fs_id,id),
 UNIQUE KEY by_login (tenant_id,fs_id,login)
);
CREATE TABLE repositories (
 tenant_id VARBINARY(255) NOT NULL, fs_id VARBINARY(255) NOT NULL,
 id BIGINT NOT NULL, owner_id BIGINT NOT NULL, name VARBINARY(63) NOT NULL,
 full_name VARBINARY(325) NOT NULL, default_branch VARBINARY(1024) NOT NULL,
 archived BOOLEAN NOT NULL, disabled BOOLEAN NOT NULL,
 PRIMARY KEY (tenant_id,fs_id,id),
 UNIQUE KEY by_name (tenant_id,fs_id,owner_id,name),
 UNIQUE KEY by_full_name (tenant_id,fs_id,full_name)
);
