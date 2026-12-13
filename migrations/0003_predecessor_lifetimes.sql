CREATE TABLE predecessor_lifetimes (
  key        BYTEA    NOT NULL,
  seq        INT      NOT NULL,
  owner_type SMALLINT NOT NULL,
  owner      BYTEA    NOT NULL,
  txid       BYTEA    NOT NULL,
  PRIMARY KEY (key, seq)
);
