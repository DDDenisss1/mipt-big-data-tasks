# HBase: аналитика игровых событий

Учебный проект ФПМИ МФТИ: распределённая предагрегация с Spark и чтение результатов из HBase через HappyBase.

## Запуск

Нужны Spark, HBase с запущенным Thrift 1 и `happybase` на драйвере и executors. Используйте отдельную тестовую таблицу.

```bash
export HBASE_HOST=localhost
export HBASE_PORT=9090
export HBASE_TABLE=pubg_kills_by_second
export PUBG_INPUT="$PWD/data_pubg.txt"
bash writer_run.sh
bash reader_run.sh --start 105 --end 150 --match demo_match
```

По умолчанию таблица создаётся без сжатия. Для сервера с поддержкой Snappy можно задать `HBASE_COMPRESSION=SNAPPY`.

Запускайте из этого каталога. При локальном пути Spark должен работать локально либо видеть этот файл на всех узлах. В репозитории синтетический CSV; полные данные курса не включены.

[Модель хранения и особенности реализации](DESCRIPTION%20TASK.md).
