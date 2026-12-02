# Отказ TaskManager

Код замера: [8ccc662](https://github.com/Tasher239/nis2-team-04/tree/8ccc662a1e542d01ac2c71291e773ffbbdb7cbd6).
[Отчет](failure-smoke.json), [вход, выход и журналы](run.tar.gz).
Настройки и версия Java сохранены в отчете; пути в нем относятся к исходному стенду.

Повторная проверка из корня репозитория:

```sh
mkdir -p output/kt2-failure-check
tar -xzf nis/evidence/kt2/taskmanager-failure/run.tar.gz -C output/kt2-failure-check
INPUT_PATH=output/kt2-failure-check/input.jsonl PYTHONPATH=src .venv/bin/python -m flink_recovery check output/kt2-failure-check/run
PYTHONPATH=src .venv/bin/python -m flink_recovery metrics output/kt2-failure-check/run --attempts
```

Новый запуск на сгенерированном входе:

```sh
INPUT_PATH=data/generated/purchases.jsonl RUN_NAME=tm-failure-new PARALLELISM=2 \
  PYTHONPATH=src .venv/bin/python -m flink_recovery failure-smoke \
  --events-after-checkpoint 100 --event-delay-ms 1 --timeout-s 180
```
