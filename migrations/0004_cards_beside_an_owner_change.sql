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
