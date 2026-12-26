# 🔥 Spark Task: Shortest Path Search with BFS

*Учебная задача курса "Хранение и обработка больших объемов данных", ФПМИ МФТИ, 2026*

---

## 📋 Условие задачи

### Исходные данные

**Датасет:** Граф социальных связей Twitter  
**Путь на кластере:** 
- Полный: `/data/twitter/twitter_sample.txt`
- Тестовый: `/data/twitter/twitter_sample_small.txt`

**Формат данных:**

user_id \t follower_id

Каждая строка задаёт связь user–follower; для поиска по условию используем направление **follower_id → user_id**.

### Задание

Найти длину кратчайшего пути между вершинами **12** и **34** ориентированного графа, реализовав алгоритм **BFS (Breadth-First Search / Поиск в ширину)**.

**Требования:**
1. Решить задачу **двумя способами**:
   - С помощью **RDD API**
   - С помощью **DataFrame API**
   
2. Замерить **CPU time** (не wall time, поскольку он измеряет время с учётом загруженности кластера)

3. Вывести путь в формате: `12,42,57,34` (последовательность вершин через запятую, без пробелов)

4. Оптимизация: можно остановить алгоритм раньше, чем закончится поиск в ширину, так как достаточно найти **один путь**

По возможности, необходимо избегать написания UDF, поскольку UDF ухудшают производительность. Вместо этого внимательно изучите возможности pyspark.sql.functions. Вам точно пригодится этот модуль.

🔹**Стартовый фрагмент кода**

От этого фрагмента кода можно отталкиваться при решении задачи. Этот код не эффективный поэтому он не будет работать в системе проверки. Его цель - дать понимание, от чего отталкиваться в задаче.

```python
def parse_edge(s):
  user, follower = s.split("\t")
  return (int(user), int(follower))

def step(item):
  prev_v, prev_d, next_v = item[0], item[1][0], item[1][1]
  return (next_v, prev_d + 1)

def complete(item):
  v, old_d, new_d = item[0], item[1][0], item[1][1]
  return (v, old_d if old_d is not None else new_d)

n = 400  # number of partitions
edges = sc.textFile("/data/twitter/twitter_sample_small.txt").map(parse_edge)
forward_edges = edges.map(lambda e: (e[1], e[0])).partitionBy(n).persist()

x = 12
d = 0
distances = sc.parallelize([(x, d)]).partitionBy(n)
while True:
  candidates = distances.join(forward_edges, n).map(step)
  new_distances = distances.fullOuterJoin(candidates, n).map(complete, True).persist()
  count = new_distances.filter(lambda i: i[1] == d + 1).count()
  if count > 0:
    d += 1
    distances = new_distances
  else:
    break
```
🔹Код для создания SparkContext.

```python
from pyspark import SparkContext, SparkConf

config = SparkConf().setAppName("my_super_app").setMaster("local[3]")  # конфиг, в котором указываем название приложения и режим выполнения (local[*] для локального запуска, yarn для запуска через YARN). В систему сдаём код с мастером YARN.
sc = SparkContext(conf=config)  # создаём контекст, пользуясь конфигом
```


---

## 🚀 Запуск публичной версии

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


Пути исходного кластера и примеры из условия — исторические; локальные команды выше работают с синтетическими данными. Для сравнения производительности распределённых реализаций нужны повторные wall-clock замеры в одинаковом окружении.
