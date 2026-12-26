# Проверки проекта

Репозиторий содержит небольшие синтетические выборки. Проверки не требуют доступа к учебному кластеру или исходным данным курса.

## Автоматические тесты

Для шести тестов без внешних сервисов достаточно Python 3:

```bash
python -m unittest discover -s tests -p test_local.py -v
```

Для полного набора из восьми тестов нужны Python 3.8+ и Java 17:

```bash
python -m pip install -r 03-spark/requirements-local.txt
python -m unittest discover -s tests -v
```

Без PySpark два теста Spark будут пропущены; это не считается полноценным прогоном.

## Интеграционные сценарии

Для этих сценариев требуется развернуть сервисы и выполнить команды из README соответствующего раздела. Используйте отдельную тестовую базу, таблицы, топик и каталоги HDFS. Для Hive задайте UTC.

| Раздел | Проверяемое действие | Ожидаемый результат |
|---|---|---|
| MapReduce 1 | Два этапа Hadoop Streaming на `wiki_data_part.txt` | `apache 3`, `london 3`, `machine 2`, `parisian 2` |
| MapReduce 2 | Два этапа Hadoop Streaming на синтетическом логе | `demo_alice 1.5 2`, `demo_bob 0.0 1` |
| Hive 1 | Чтение JSON SerDe | 7 строк; вложенные поля и даты распознаны |
| Hive 2 | Запись и выборка TEXTFILE, ORC, Parquet | Во всех трёх случаях `DEMO_B 200` |
| Hive 3 | Максимум выручки по дням | `DEMO_A 1 170.0`, `DEMO_B 1 200.0` |
| Hive 4 | Сравнение средних до и после 13:00 | `DEMO_A 100 35` |
| Hive 5 | Чек после закрытия смены | `DEMO_A` |
| Spark 1 | BFS на RDD и DataFrame | `[12, 90, 34]`; также проверяется начальная вершина и недостижимая цель |
| Spark 2 | NPMI и минимальная частота | `new_york`; пустой результат при отсутствии биграмм |
| Streaming 1 | HDFS → Spark DStream → HyperLogLog | `seg_windows 2`, `seg_firefox 1`, `seg_iphone 1` |
| Kafka 2–3 | HDFS → KafkaProducer → KafkaConsumer | 4 сообщения |
| Kafka 4 | Legacy DirectStream, полный тестовый топик | `seg_windows 2`, `seg_firefox 1`, `seg_iphone 1` |
| Kafka 5 | DirectStream, одна партиция, offsets `[1, 3)` | `seg_windows 1`, `seg_iphone 1`, `seg_firefox 0` |
| HBase | Spark writer → HBase Thrift → reader, `[105, 150]` | `demo_type_a 1`, `demo_type_b 1` |

Для Kafka 2–5 создайте новый топик с одной партицией и отправьте строки файла в исходном порядке, без других сообщений. Для задач 4–5 потребуется отдельное историческое окружение Spark 2.3.0, Python 3.6 и Java 8. Hive, Hadoop и Kafka проверяются на локальных сервисах, а не на промышленном кластере; масштабируемость, отказоустойчивость и производительность требуют отдельных испытаний.
