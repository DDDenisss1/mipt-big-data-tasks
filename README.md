# 🎓 mipt-big-data-tasks

> **Учебные задачи по курсу "Хранение и обработка больших объемов данных"**  
> ФПМИ МФТИ, 2026 | ДПО «Разработчик Big Data»

[![Platform](https://img.shields.io/badge/Platform-Linux-blue)](https://www.kernel.org/)
[![Hadoop](https://img.shields.io/badge/Hadoop-Streaming-green)](https://hadoop.apache.org/)
[![Hive](https://img.shields.io/badge/Hive-SQL-blue)](https://hive.apache.org/)
[![PySpark](https://img.shields.io/badge/PySpark-3.5.3-orange)](https://spark.apache.org/)
[![Kafka](https://img.shields.io/badge/Kafka-Streaming-blue)](https://kafka.apache.org/)
[![HBase](https://img.shields.io/badge/HBase-NoSQL-green)](https://hbase.apache.org/)


Бейджи отражают технологии проекта; версия PySpark 3.5.3 зафиксирована в `03-spark/requirements-local.txt`. Hive 2.3.9 использовался для локальных проверок, а legacy Spark Streaming требует отдельного окружения. Версии исходного учебного кластера указаны в описаниях задач.

---

## ℹ️ О репозитории

Этот репозиторий содержит **решения учебных задач** по работе с большими данными в рамках курса ФПМИ МФТИ. 

Здесь представлены:
- ✅ **MapReduce** задачи на Python с использованием Hadoop Streaming
- ✅ **Apache Hive** запросы для анализа данных о транзакциях ККТ
- ✅ **Apache Spark** задачи: BFS поиск кратчайшего пути (RDD + DataFrame API), извлечение коллокаций через NPMI
- ✅ **Kafka & Real-time processing**: эвристическая сегментация пользователей с HyperLogLog, Spark Streaming интеграция (Direct API), управление offset'ами и партициями
- ✅ **HBase (NoSQL)**: анализ логов PUBG — writer на Spark с предагрегацией и бакетированием времени, reader с Point Lookup и full scan для TOP-10

Каждое решение включает:
- Исходный код (SQL/Python скрипты)
- Подробную документацию с разбором архитектуры
- Объяснение принятых решений и альтернативных подходов

---

## 📂 Проекты

| Раздел | Что реализовано | Технологии |
|---|---|---|
| [01 — MapReduce](01-mapreduce/) | Двухэтапная агрегация текстов и игровых логов, Top-N | Python, Hadoop Streaming, HDFS, YARN |
| [02 — Hive](02-hive/) | JSON SerDe, сравнение форматов хранения, аналитические запросы | Hive SQL, TEXTFILE, ORC, Parquet |
| [03 — Spark](03-spark/) | Распределённый BFS (RDD и DF), коллокации по NPMI | PySpark, Spark SQL |
| [04 — Streaming & Kafka](04-realtime-kafka/) | Сегментация, HyperLogLog, producer/consumer, offsets | Spark Streaming, Kafka, HDFS |
| [05 — NoSQL](05-NoSQL/) | Предагрегация и аналитическое чтение временных диапазонов | Spark, HBase, HappyBase |

## 🚀 Воспроизводимость

- Локальные тесты MapReduce, границ offsets и чтения HBase с тестовыми данными: `python3 -m unittest discover -s tests -v`.
- Для Spark BFS/NPMI предусмотрены синтетические данные, локальный запуск и отдельный файл зависимостей.
- Для Hive, Kafka и HBase требуются соответствующие запущенные сервисы. Параметры окружения и инструкции находятся в разделах; оригинальные пути учебного кластера не являются общедоступными.
- Старые Spark Streaming задачи используют исторический Spark 2.3 / Scala 2.11 connector; зависимости разделены с современным локальным PySpark.
- Исторические замеры выполнения сохранены как результаты учебного эксперимента, а не обещание производительности на другой инфраструктуре.

В публичной версии примеры данных заменены на синтетические. Полные датасеты курса и логи кластера не распространяются.

Подробные команды и ожидаемые результаты: [проверки проекта](tests/README.md).


---

## ✅ Что можно делать

📖 Изучать код и документацию для образовательных целей

💡 Использовать как референс при решении похожих задач

💬 Обсуждать подходы и архитектуры

⭐ Добавлять репозиторий в избранное


## ❌ Что нельзя делать

🚫 Выдавать решения за свои собственные при сдаче работ

🚫 Использовать для нечестного получения оценок

🚫 Коммерческое использование без согласования

Отдельная открытая лицензия не заявлена; права на сторонние материалы принадлежат их правообладателям.


## 🔗 Другие учебные проекты

- [Linux, Docker, Ansible и CI/CD](https://github.com/DDDenisss1/mipt-tpos-tasks)
- [Машинное обучение на больших данных](https://github.com/DDDenisss1/mipt-ML-tasks)
