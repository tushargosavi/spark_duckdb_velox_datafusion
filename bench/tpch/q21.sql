-- Q21 rewritten from EXISTS/NOT-EXISTS to the equivalent aggregation form
-- (same engine-compat route as the q11/q15/q22 rewrites):
--   EXISTS(other supplier in the order)        <=> order has >= 2 distinct suppliers
--   NOT EXISTS(other supplier late in order)   <=> the order's only late supplier
--                                                  is l1's (l1 is late itself),
--                                                  i.e. distinct late suppliers = 1
-- Reason: DuckDB's substrait consumer plans the compound-condition semi/anti
-- joins of the original as blockwise nested-loop joins (non-terminating at
-- scale); see docs/superpowers/coverage.md root-cause notes.
WITH order_suppliers AS (
    SELECT
        l_orderkey,
        count(DISTINCT l_suppkey) AS n_supp
    FROM
        lineitem
    GROUP BY
        l_orderkey
),
late_suppliers AS (
    SELECT
        l_orderkey,
        count(DISTINCT l_suppkey) AS n_late
    FROM
        lineitem
    WHERE
        l_receiptdate > l_commitdate
    GROUP BY
        l_orderkey
)
SELECT
    s_name,
    count(*) AS numwait
FROM
    supplier,
    lineitem l1,
    orders,
    nation,
    order_suppliers os,
    late_suppliers ls
WHERE
    s_suppkey = l1.l_suppkey
    AND o_orderkey = l1.l_orderkey
    AND os.l_orderkey = l1.l_orderkey
    AND ls.l_orderkey = l1.l_orderkey
    AND o_orderstatus = 'F'
    AND l1.l_receiptdate > l1.l_commitdate
    AND os.n_supp >= 2
    AND ls.n_late = 1
    AND s_nationkey = n_nationkey
    AND n_name = 'SAUDI ARABIA'
GROUP BY
    s_name
ORDER BY
    numwait DESC,
    s_name
LIMIT 100
