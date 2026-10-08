-- Fragment lifecycle state. Presence of a row means the hash exists in some
-- state; absence means "never stored" (or fully garbage-collected after an
-- obliteration completed and the row was pruned, if that's ever added).
--
-- 0 = Stored, 1 = Obliterating, 2 = Obliterated. Kept as a plain SMALLINT
-- rather than an enum type so advancing it is a single comparable value in
-- the CAS below.
CREATE TABLE fragment_state (
    hash  BYTEA PRIMARY KEY,
    state SMALLINT NOT NULL
);

-- Which (partition, context) tuples currently reference a hash. A row here,
-- together with fragment_state.state = Stored, is what makes a hash
-- retrievable for that partition/context.
--
-- The primary key doubles as the index for both lookups this store needs:
-- "does any row exist for this hash" (leftmost prefix) and "does any row
-- exist for this hash in this partition" (leftmost two columns) — no
-- secondary index required.
CREATE TABLE fragment_associations (
    hash      BYTEA NOT NULL,
    partition BYTEA NOT NULL,
    context   BYTEA NOT NULL,
    PRIMARY KEY (hash, partition, context)
);
