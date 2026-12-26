# 🔥 Apache Spark

| Задача | Реализация |
|---|---|
| [BFS](task1/) | RDD и DataFrame: кратчайший путь |
| [Коллокации](task2/) | DataFrame, оконные функции, NPMI |

## 🚀 Локальный запуск (PySpark 3.5.3, Python 3.10–3.12, Java 17)

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements-local.txt
cd task1
spark-submit --master 'local[2]' task1_df.py --input data_twitter_sample.txt --start 12 --target 34
spark-submit --master 'local[2]' task1_rdd.py --input data_twitter_sample.txt --start 12 --target 34
cd ../task2
spark-submit --master 'local[2]' task2_df.py --articles data_wiki_en_articles_part --stop-words stop_words.txt --min-count 2
```

Сэмплы синтетические. Для учебного кластера можно передать HDFS-пути вместо локальных файлов и выбрать YARN через spark-submit. Legacy-стриминг из следующего раздела использует отдельное окружение.

## 🛠 Стек технологий

- RDD API — управление ключами, партиционированием и распределёнными join.
- DataFrame API и Spark SQL — оптимизация плана Catalyst, встроенные функции, оконные операции.
- PySpark, Python, Java, Hadoop/YARN — локальный и кластерный запуск.

## 🎓 Чему я научился

- Реализовывать итеративный BFS на RDD и DataFrame, сохранять путь, исключать посещённые вершины и освобождать кэши.
- Выполнять нормализацию текста, удаление стоп-слов и формирование биграмм внутри документа.
- Вычислять частоты и NPMI средствами DataFrame API без Python UDF.
- Сравнивать реализации по корректности, а исторические замеры CPU отличать от воспроизводимого benchmark.
