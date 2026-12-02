# Flink: рейскейлинг и восстановление

**Проектное задание:** [P14-B. Flink: рейскейлинг и восстановление](https://distsys.ru/osukhoroslov/nis2/src/branch/main/project-tasks/p14-b-flink-rescaling-recovery.md)

**Участники:**

- Асадуллин Айдар
- Костин Даниил
- Поляков Иван

## Запуск

Нужны Python 3.12, JDK 17 и [uv](https://docs.astral.sh/uv/).

```text
uv sync
cp .env.example .env
export JAVA_HOME=/path/to/jdk-17

uv run flink-recovery generate
uv run flink-recovery run
uv run flink-recovery check
uv run flink-recovery metrics
uv run pytest
```

Параметры находятся в `.env`, их можно переопределить переменными окружения.
`generate` создает вход, `run` запускает Flink, `check` сверяет выход с входом,
а `metrics` считает паузу, время восстановления и throughput. Результаты лежат
в `output/<RUN_NAME>/`: выходные файлы, `commands.jsonl` и `run.json`.

Один эксперимент сохранения и восстановления на сгенерированном входе:

```sh
RUN_NAME=smoke-rescale PARALLELISM=2 uv run flink-recovery recovery-smoke --restore-parallelism 4
RUN_NAME=smoke-restart PARALLELISM=2 uv run flink-recovery recovery-smoke --restore-parallelism 2
```

Команда ждет статус `RUNNING`, через 10 секунд останавливает задание с canonical
savepoint, измеряет снимок, восстанавливает задание и проверяет полный выход.
`--stop-after-s` меняет задержку. Вход должен содержать события до и после
восстановления. Для каждого эксперимента нужен новый `RUN_NAME`.

В каталоге запуска появятся `savepoint.json`, `recovery-smoke.json` и, при ошибке,
`failure.txt`. Снимок лежит в `output/savepoints/<RUN_NAME>/`.

Можно восстановить остановленное задание отдельно: `run --savepoint /путь/к/savepoint`.
Для этого сохраняются исходные `INPUT_PATH`, `RUN_NAME`, выходной каталог и нужный
`PARALLELISM`. На один каталог допускается одно восстановление.

Для остановки по прогрессу и проверки владения ключами:

```sh
RUN_NAME=kt2-restart PARALLELISM=2 EVENT_DELAY_MS=1 uv run flink-recovery recovery-smoke --restore-parallelism 2 --stop-after-events 20000
RUN_NAME=kt2-rescale PARALLELISM=2 EVENT_DELAY_MS=1 uv run flink-recovery recovery-smoke --restore-parallelism 4 --stop-after-events 20000
```

Используйте одинаковый вход (например, 1000 пользователей и 100 покупок на каждого).
Остановка запрашивается после указанного числа попыток и появления всех ключей;
пока создается savepoint, обработка продолжается. Поэтому фактическое число записей
до восстановления в `recovery-smoke.json` может отличаться между запусками. Его
нужно сопоставить перед сравнением времен и размеров. `partitioning` показывает
отдельно по фазам отсутствующие ключи, конфликты владения и номера подзадач;
ненулевой код возврата означает ошибку этой проверки или проверки агрегатов.
`EVENT_DELAY_MS` замедляет обработку, чтобы вход не закончился до остановки;
эти измерения нельзя сравнивать с запусками без задержки.

## Отказ TaskManager

```sh
RUN_NAME=tm-failure-demo PYTHONPATH=src .venv/bin/python -m flink_recovery failure-smoke
PYTHONPATH=src .venv/bin/python -m flink_recovery check output/tm-failure-demo
PYTHONPATH=src .venv/bin/python -m flink_recovery metrics output/tm-failure-demo --attempts
```

Сценарий запускает отдельные JobManager и TaskManager, создает checkpoint,
обрабатывает еще не менее 100 событий и аварийно завершает TaskManager. После запуска
замены проверяет восстановление из checkpoint, повторы и итоговые количества и суммы, затем
завершает процессы. Для повтора нужен новый `RUN_NAME`.

В `output/<RUN_NAME>/` сохраняются `failure-smoke.json`, `commands.jsonl`,
попытки в `attempts/` и логи процессов. При ошибке - `failure.txt`.
`check` читает зафиксированный выход, `metrics --attempts` учитывает повторы.

`metrics.pause_s` - от последней попытки перед сбоем до первой после восстановления.
`metrics.recovery_s` - от команды запуска замены до первой попытки,
`failure_to_first_event_s` - от команды завершения старого TaskManager до первой
попытки после восстановления. Все времена в секундах.

Периодический интервал checkpoint - один час.
Задержка по умолчанию - 1 мс на событие (`--event-delay-ms`), число событий
после checkpoint меняет `--events-after-checkpoint`.

## Влияние файлового источника

`source-smoke` восстанавливает задание с тем же параллелизмом и сохраняет
реальную позицию reader из savepoint, размер состояния и время до первого события.
Для серии с разными позициями и числом пользователей запустите:

```sh
uv run python scripts/run_source_study.py --root output/ivan-source-new
uv run python scripts/compare_source_study.py output/ivan-source-new --full-check > output/ivan-source-new/summary.json
```

Скрипт сам создаст входы на миллион покупок, выполнит пять опытов и сохранит
журналы и выборки памяти. Нужен новый каталог `--root` и JDK 17.
[Условия сравнения](nis/experiment-plan.md#отдельная-проверка-файлового-источника) и
[результаты КТ2](nis/checkpoints/02.md#влияние-файлового-источника).

## Навигация

- [Описание проекта](nis/project.md)
- [План эксперимента](nis/experiment-plan.md)
- [Контрольная точка 1](nis/checkpoints/01.md)
- [Контрольная точка 2](nis/checkpoints/02.md)
- Код: [команды CLI](src/flink_recovery/cli/main.py), [запуск Flink](src/flink_recovery/streaming/runner.py)
- Тесты: [проверка результата](tests/domain/test_validation.py), [расчет метрик](tests/domain/test_metrics.py)
- Данные: [data/purchases.jsonl](data/purchases.jsonl), крупные входы генерируются командой `generate`
