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

CREATE TABLE predecessor_lifetimes (
  key        BYTEA    NOT NULL,
  seq        INT      NOT NULL,
  owner_type SMALLINT NOT NULL,
  owner      BYTEA    NOT NULL,
  PRIMARY KEY (key, seq)
);

CREATE TEMP TABLE ignored_mints ON COMMIT DROP AS
SELECT c.txid, c.idx, h.id AS minted_by, h.key, h.registry
FROM cards c
JOIN history h ON h.txid = c.txid AND h.key = c.key AND h.op = 2
JOIN LATERAL (
  SELECT (p.state).owner_type AS owner_type, (p.state).owner AS owner
  FROM history p
  WHERE p.key = h.key AND p.id < h.id AND (p.state).owner IS NOT NULL
  ORDER BY p.id DESC
  LIMIT 1
) before ON true
WHERE c.idx = 1
  AND (before.owner_type, before.owner) IS DISTINCT FROM ((h.state).owner_type, (h.state).owner);

CREATE TEMP TABLE ignored_next ON COMMIT DROP AS
SELECT n.id, n.op
FROM ignored_mints i
JOIN LATERAL (
  SELECT x.id, x.op
  FROM history x
  WHERE x.key = i.key AND x.registry = i.registry AND x.id > i.minted_by
  ORDER BY x.id
  LIMIT 1
) n ON true;

UPDATE history SET card = CASE card WHEN 1 THEN 0 WHEN 2 THEN 3 ELSE card END
WHERE id IN (SELECT minted_by FROM ignored_mints);

DELETE FROM history WHERE op = 6 AND id IN (SELECT id FROM ignored_next);

UPDATE history SET card = CASE card WHEN 2 THEN 1 WHEN 3 THEN 0 ELSE card END
WHERE op <> 6 AND id IN (SELECT id FROM ignored_next);

DELETE FROM cards WHERE (txid, idx) IN (SELECT txid, idx FROM ignored_mints);
