-- Rewritten from the official TPC-H Q11: the uncorrelated scalar subquery in
-- HAVING is lifted into a 1-row CTE and cross-joined, so the Substrait plan
-- contains no Subquery expression (which DuckDB 1.4.3's consumer rejects).
-- Semantically identical to the official query.
WITH total AS (
    SELECT
        sum(ps_supplycost * ps_availqty) * 0.0001000000 AS threshold
    FROM
        partsupp,
        supplier,
        nation
    WHERE
        ps_suppkey = s_suppkey
        AND s_nationkey = n_nationkey
        AND n_name = 'GERMANY'
)
SELECT
    ps_partkey,
    sum(ps_supplycost * ps_availqty) AS value
FROM
    partsupp,
    supplier,
    nation,
    total
WHERE
    ps_suppkey = s_suppkey
    AND s_nationkey = n_nationkey
    AND n_name = 'GERMANY'
GROUP BY
    ps_partkey,
    total.threshold
HAVING
    sum(ps_supplycost * ps_availqty) > total.threshold
ORDER BY
    value DESC
