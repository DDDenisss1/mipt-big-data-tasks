ADD JAR ${hiveconf:serde_jar};

SET hive.cli.print.header=false;
SET mapred.input.dir.recursive=true;
SET hive.mapred.supports.subdirectories=true;

USE ${hiveconf:demo_db};

DROP TABLE IF EXISTS kkt_transactions_text;

CREATE EXTERNAL TABLE kkt_transactions_text (
    subtype STRING,
    userInn STRING,
    totalSum BIGINT,
    dateTime STRING,
    kktRegId STRING
)
STORED AS TEXTFILE
LOCATION '${hiveconf:output_path}/kkt_text';

INSERT OVERWRITE TABLE kkt_transactions_text
SELECT subtype, content.userInn, content.totalSum, content.dateTime, content.kktRegId
FROM kkt_transactions;
