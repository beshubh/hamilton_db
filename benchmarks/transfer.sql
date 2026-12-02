-- Moves 1 between two accounts drawn from the first :hot ids. A smaller
-- :hot means more transactions touch the same rows and conflict. The sum of
-- all balances stays 0 whatever commits or aborts; client.sh checks it.
\set a random(1, :hot)
\set b random(1, :hot)
BEGIN;
UPDATE accounts SET balance = balance - 1 WHERE id = :a;
UPDATE accounts SET balance = balance + 1 WHERE id = :b;
COMMIT;
