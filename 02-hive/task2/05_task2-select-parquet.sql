ADD JAR ${hiveconf:serde_jar};

SET hive.cli.print.header=false;
SET mapred.input.dir.recursive=true;
SET hive.mapred.supports.subdirectories=true;

USE ${hiveconf:demo_db};

SELECT userInn, SUM(totalSum) AS profit
FROM kkt_transactions_parquet
WHERE subtype = 'receipt' AND userInn IS NOT NULL AND totalSum IS NOT NULL
GROUP BY userInn
ORDER BY profit DESC, userInn ASC
LIMIT 1;
