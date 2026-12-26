ADD JAR ${hiveconf:serde_jar};

USE ${hiveconf:demo_db};

SELECT
    content.kktRegId,
    content.userInn,
    subtype,
    content.totalSum,
    from_unixtime(
        CAST(regexp_extract(content.dateTime, '(\\d{13})', 1) AS BIGINT) DIV 1000
    ) AS dateTime
FROM kkt_transactions
LIMIT 50;
