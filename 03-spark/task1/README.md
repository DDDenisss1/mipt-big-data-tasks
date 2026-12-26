# Spark — кратчайший путь (BFS)

Сравнение реализации распределённого BFS с RDD API и DataFrame API.
Строка TSV `user<TAB>follower` задаёт направленное ребро follower → user.
Результат — путь между заданными вершинами с минимальным числом рёбер.
При нескольких путях одинаковой длины выбирается лексикографически минимальный путь.

```bash
spark-submit --master 'local[2]' task1_df.py --input data_twitter_sample.txt --start 12 --target 34
spark-submit --master 'local[2]' task1_rdd.py --input data_twitter_sample.txt --start 12 --target 34
```

На синтетическом графе ожидается `12,90,34`. Если начало совпадает с целью, выводится одна вершина. Если пути нет — `Path not found`.

[Окружение Spark](../README.md) · [Описание алгоритма](DESCRIPTION%20TASK.md) · [Исторические замеры](CPU_time.md).
