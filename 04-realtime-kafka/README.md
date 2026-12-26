# Потоковая обработка и Kafka

Пять учебных задач по сегментации аудитории, чтению и публикации сообщений.

| Задача | Реализация |
|---|---|
| [1](task1/) | Spark DStream queueStream из HDFS; HyperLogLog |
| [2](task2/) | Подсчёт сообщений Kafka |
| [3](task3/) | KafkaProducer, пачки из HDFS с интервалом 10 секунд |
| [4](task4/) | Spark Streaming Direct API, сегментация |
| [5](task5/) | Direct API с выбором партиции и границ offsets |

Входной формат: `user_id<TAB>user_agent`. Включён небольшой синтетический пример. Сегменты Windows, Firefox и iPhone могут пересекаться. HLL с error_rate=0.01 даёт приблизительную оценку, а не гарантированную точность.

## Окружение и запуск

Задачи 4–5 используют legacy Spark 2.3 / Scala 2.11 / Kafka 0.8 connector. Для локального запуска проверенная комбинация — Spark 2.3.0, Java 8 и Python 3.6. Это учебный исторический стек; с PySpark 3.x модуль `pyspark.streaming.kafka` не совместим. Требуются совместимые версии Python 3, Java, Spark и зависимости `hyperloglog`, `hdfs`, `kafka-python` (для producer и определения начальных/конечных offsets). Не устанавливайте новый PySpark в окружение этого коннектора.

```bash
export KAFKA_BROKERS=localhost:9092
export KAFKA_TOPIC=user-events
# HDFS_INPUT — каталог HDFS с отдельными файлами батчей
export HDFS_INPUT=/demo/events
bash task2/task2_run.sh "$KAFKA_TOPIC"
bash task3/task3_run.sh
bash task4/task4_run.sh
bash task5/task5_run.sh --partition 0 --offset-from 100 --offset-to 500
```

Для HDFS настройте клиент `hdfs` и Hadoop-конфигурацию; адреса NameNode и DataNode, в том числе WebHDFS-перенаправления, должны быть доступны с машины запуска. Для HDFS-клиента можно задать путь к конфигурации через `HDFSCLI_CONFIG`. Для Spark на учебном кластере можно задать `SPARK_SUBMIT=spark2-submit`. Для задач 4–5 `KAFKA_SPARK_PACKAGE` должен соответствовать вашей версии Spark и Scala.

Task5 фильтрует метаданные каждой записи: начало включительно, конец исключительно. Без явной партиции границы применяются к каждой партиции. Верхняя граница ограничивается offsets на момент начала работы. Окно работы стриминга — 120 секунд; если диапазон не дочитан, программа завершится с ошибкой вместо выдачи неполной оценки. Это не production job с durable checkpointing.

[Описание архитектуры](DESCRIPTION%20TASK.md).
