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
 default_branch VARBINARY(1024) NOT NULL,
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
 next_pr_number BIGINT NOT NULL DEFAULT 1,
 PRIMARY KEY (tenant_id,fs_id,id),
 UNIQUE KEY by_name (tenant_id,fs_id,owner_id,name),
 KEY by_owner_active_name (tenant_id,fs_id,owner_id,disabled,name),
 UNIQUE KEY by_full_name (tenant_id,fs_id,full_name)
);
CREATE TABLE repository_pull_requests (
 tenant_id VARBINARY(255) NOT NULL, fs_id VARBINARY(255) NOT NULL,
 repo_id BIGINT NOT NULL, number BIGINT NOT NULL,
 state VARBINARY(16) NOT NULL, pair_hash BINARY(32) NOT NULL, merged BOOLEAN NOT NULL,
 title VARBINARY(1024) NOT NULL, body MEDIUMTEXT NOT NULL,
 head_ref VARBINARY(1024) NOT NULL, base_ref VARBINARY(1024) NOT NULL,
 head_sha VARBINARY(40) NOT NULL, base_sha VARBINARY(40) NOT NULL,
 merge_commit_sha VARBINARY(40) NOT NULL, author_id BIGINT NOT NULL,
 pending_merge_op VARBINARY(255) NOT NULL, pending_merge_sha VARBINARY(40) NOT NULL,
 pending_head_sha VARBINARY(40) NOT NULL, pending_base_sha VARBINARY(40) NOT NULL,
 created_ms BIGINT NOT NULL, updated_ms BIGINT NOT NULL, merged_ms BIGINT NOT NULL,
 PRIMARY KEY (tenant_id,fs_id,repo_id,number),
 KEY by_state_num (tenant_id,fs_id,repo_id,state,number),
 KEY by_state_pair (tenant_id,fs_id,repo_id,state,pair_hash,number)
);
CREATE TABLE collaborators (
 tenant_id VARBINARY(255) NOT NULL, fs_id VARBINARY(255) NOT NULL,
 repo_id BIGINT NOT NULL, user_id BIGINT NOT NULL, permission VARBINARY(32) NOT NULL,
 PRIMARY KEY (tenant_id,fs_id,repo_id,user_id)
);
CREATE TABLE organization_members (
 tenant_id VARBINARY(255) NOT NULL, fs_id VARBINARY(255) NOT NULL,
 organization_id BIGINT NOT NULL, user_id BIGINT NOT NULL,
 role VARBINARY(32) NOT NULL, default_repository_permission VARBINARY(32) NOT NULL,
 PRIMARY KEY (tenant_id,fs_id,organization_id,user_id)
);
CREATE TABLE teams (
 tenant_id VARBINARY(255) NOT NULL, fs_id VARBINARY(255) NOT NULL,
 id BIGINT NOT NULL, organization_id BIGINT NOT NULL, slug VARBINARY(255) NOT NULL,
 PRIMARY KEY (tenant_id,fs_id,id),
 UNIQUE KEY by_slug (tenant_id,fs_id,organization_id,slug)
);
CREATE TABLE team_members (
 tenant_id VARBINARY(255) NOT NULL, fs_id VARBINARY(255) NOT NULL,
 team_id BIGINT NOT NULL, user_id BIGINT NOT NULL,
 PRIMARY KEY (tenant_id,fs_id,user_id,team_id)
);
CREATE TABLE team_repositories (
 tenant_id VARBINARY(255) NOT NULL, fs_id VARBINARY(255) NOT NULL,
 repo_id BIGINT NOT NULL, team_id BIGINT NOT NULL, permission VARBINARY(32) NOT NULL,
 PRIMARY KEY (tenant_id,fs_id,repo_id,team_id)
);
CREATE TABLE branch_protections (
 tenant_id VARBINARY(255) NOT NULL, fs_id VARBINARY(255) NOT NULL,
 repo_id BIGINT NOT NULL, branch_name VARBINARY(1024) NOT NULL,
 enforce_admins BOOLEAN NOT NULL, required_signatures BOOLEAN NOT NULL,
 allow_force_pushes BOOLEAN NOT NULL DEFAULT FALSE, allow_deletions BOOLEAN NOT NULL DEFAULT FALSE,
 restrictions_json TEXT NOT NULL, required_pull_request_json TEXT NOT NULL,
 required_status_checks_json TEXT NOT NULL,
 PRIMARY KEY (tenant_id,fs_id,repo_id,branch_name)
);
CREATE TABLE rulesets (
 tenant_id VARBINARY(255) NOT NULL, fs_id VARBINARY(255) NOT NULL,
 repo_id BIGINT NOT NULL, id BIGINT NOT NULL, target VARBINARY(32) NOT NULL,
 enforcement VARBINARY(32) NOT NULL, conditions_json TEXT NOT NULL, rules_json TEXT NOT NULL,
 PRIMARY KEY (tenant_id,fs_id,repo_id,id)
);
CREATE TABLE commit_statuses (
 tenant_id VARBINARY(255) NOT NULL, fs_id VARBINARY(255) NOT NULL,
 repo_id BIGINT NOT NULL, commit_sha BINARY(40) NOT NULL, context VARBINARY(255) NOT NULL,
 updated_at DATETIME(6) NOT NULL, id BIGINT NOT NULL, state VARBINARY(32) NOT NULL,
 PRIMARY KEY (tenant_id,fs_id,repo_id,commit_sha,context,updated_at,id)
);
CREATE TABLE workflow_runs (
 tenant_id VARBINARY(255) NOT NULL, fs_id VARBINARY(255) NOT NULL,
 repo_id BIGINT NOT NULL, head_sha BINARY(40) NOT NULL, name VARBINARY(255) NOT NULL,
 updated_at DATETIME(6) NOT NULL, id BIGINT NOT NULL, status VARBINARY(32) NOT NULL,
 conclusion VARBINARY(32) NOT NULL,
 PRIMARY KEY (tenant_id,fs_id,repo_id,head_sha,name,updated_at,id)
);
CREATE TABLE ags_policy_coordinations (
 tenant_id VARBINARY(255) NOT NULL, fs_id VARBINARY(255) NOT NULL,
 change_id VARBINARY(255) NOT NULL, fs_generation BIGINT NOT NULL,
 state VARBINARY(16) NOT NULL,
 attempts INT NOT NULL, next_due BIGINT NOT NULL, updated_ms BIGINT NOT NULL,
 PRIMARY KEY (tenant_id,fs_id,change_id),
 KEY by_state_due (tenant_id,fs_id,state,next_due,change_id)
);
