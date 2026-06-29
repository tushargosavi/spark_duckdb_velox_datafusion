-- Rewritten from the official TPC-H Q22: the uncorrelated avg(c_acctbal) scalar
-- subquery is lifted into a 1-row CTE and cross-joined. The NOT EXISTS stays
-- (it compiles to an anti-join, now supported by the patched extension), so the
-- Substrait plan has no Subquery expression. Semantically identical to the official.
WITH avgbal AS (
    SELECT
        avg(c_acctbal) AS avg_acctbal
    FROM
        customer
    WHERE
        c_acctbal > 0.00
        AND substring(c_phone FROM 1 FOR 2) IN ('13', '31', '23', '29', '30', '18', '17')
)
SELECT
    cntrycode,
    count(*) AS numcust,
    sum(c_acctbal) AS totacctbal
FROM (
    SELECT
        substring(c_phone FROM 1 FOR 2) AS cntrycode,
        c_acctbal
    FROM
        customer,
        avgbal
    WHERE
        substring(c_phone FROM 1 FOR 2) IN ('13', '31', '23', '29', '30', '18', '17')
        AND c_acctbal > avgbal.avg_acctbal
        AND NOT EXISTS (
            SELECT
                *
            FROM
                orders
            WHERE
                o_custkey = c_custkey)) AS custsale
GROUP BY
    cntrycode
ORDER BY
    cntrycode
