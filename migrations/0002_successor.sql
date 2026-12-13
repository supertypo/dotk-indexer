ALTER TABLE history ADD COLUMN registry SMALLINT NOT NULL DEFAULT 0;

CREATE TABLE successor_deeds (
  key            BYTEA PRIMARY KEY,
  kind           SMALLINT NOT NULL,
  name           TEXT,
  owner_type     SMALLINT,
  owner          BYTEA,
  claim          BYTEA,
  outpoint_txid  BYTEA,
  outpoint_index INT,
  value          BIGINT,
  accepted_daa   BIGINT
);
CREATE INDEX successor_deeds_owner ON successor_deeds (owner_type, owner) WHERE kind = 0;
CREATE INDEX successor_deeds_name  ON successor_deeds (name)              WHERE kind = 0;

CREATE TABLE successor_gaps (
  lo             BYTEA  PRIMARY KEY,
  hi             BYTEA  NOT NULL,
  root           BYTEA  NOT NULL,
  count          BIGINT NOT NULL,
  next           BIGINT NOT NULL,
  outpoint_txid  BYTEA  NOT NULL,
  outpoint_index INT    NOT NULL
);

CREATE TABLE commits (
  txid         BYTEA  NOT NULL,
  idx          INT    NOT NULL,
  commitment   BYTEA  NOT NULL,
  funder_spk   BYTEA  NOT NULL,
  value        BIGINT NOT NULL,
  accepted_daa BIGINT NOT NULL,
  PRIMARY KEY (txid, idx)
);
CREATE INDEX commits_funder     ON commits (funder_spk);
CREATE INDEX commits_commitment ON commits (commitment);

CREATE TABLE migration_list (
  idx        INT      PRIMARY KEY,
  name       TEXT     NOT NULL,
  owner_type SMALLINT NOT NULL,
  owner      BYTEA    NOT NULL
);

CREATE TABLE successor_events (
  block_hash BYTEA  NOT NULL,
  seq        INT    NOT NULL,
  blue_score BIGINT NOT NULL,
  undo       TEXT   NOT NULL,
  PRIMARY KEY (block_hash, seq)
);
CREATE INDEX successor_events_blue ON successor_events (blue_score);
