-- Rewritten from the official TPC-H Q15: the "= (SELECT max(total_revenue) ...)"
-- scalar subquery is lifted into a second CTE and joined, so the Substrait plan
-- has no Subquery expression (rejected by DuckDB 1.4.3's consumer).
-- Semantically identical to the official query.
WITH revenue AS (
    SELECT
        l_suppkey AS supplier_no,
        sum(l_extendedprice * (1 - l_discount)) AS total_revenue
    FROM
        lineitem
    WHERE
        l_shipdate >= CAST('1996-01-01' AS date)
        AND l_shipdate < CAST('1996-04-01' AS date)
    GROUP BY
        supplier_no
),
maxrev AS (
    SELECT
        max(total_revenue) AS mx
    FROM
        revenue
)
SELECT
    s_suppkey,
    s_name,
    s_address,
    s_phone,
    total_revenue
FROM
    supplier,
    revenue,
    maxrev
WHERE
    s_suppkey = supplier_no
    AND total_revenue = maxrev.mx
ORDER BY
    s_suppkey
