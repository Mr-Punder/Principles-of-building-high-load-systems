# Домашняя работа 3: Kafka

конфигурация: 3 брокера Kafka KRaft, 3 продюсера, 3 консьюмера и PostgreSQL.
За работой системы наблюдаю через логи, Kafka CLI и `verify`.

## Запуск

Нужен Docker с Compose. Из корня репозитория:

```bash
cd hw3
export KEY_MODE=user_id EVENTS_PER_PRODUCER=1000
docker compose up -d --build
```

После завершения продюсеров дождаться `LAG=0` у всех партиций. проверить состояние:

```bash
docker compose exec -T kafka-1 /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server kafka-1:9092 --group events-processor --describe
```

Проверка и остановка:

```bash
docker compose run --rm --no-deps verify
docker compose stop
```

`docker compose down -v` удаляет данные перед новым опытом.
Для запуска без ключа задать `export KEY_MODE=none`.

## Контрольный прогон

продюсеры с `KEY_MODE=user_id`: по 1000 событий от каждого,
скорость 100 событий/с на продюсер, задержка обработки 20 мс, коммита — 0 мс.

получил **3000 событий: 2937 в PostgreSQL и 63 в DLT**.
При проверке не обнаружил пропусков, повторных записей в sink и нарушений
порядка. Итоговый lag — 0.

## Эксперимент 1: убийство консьюмера

**Гипотеза.** Я ожидаю, что после `SIGKILL` партиции погибшего консьюмера
перейдут оставшимся, а обработка продолжится с закоммиченных оффсетов.
События, записанные в sink
до аварии, но не подтверждённые коммитом, могут прийти повторно — их подавит
дедупликация. При `KEY_MODE=user_id` не ожидаю потерь и нарушений порядка.
Число повторных доставок зависит от момента выключения консьюмера и может быть нулевым.

**Порядок действий:**

1. Запустил отдельный Compose-проект на чистых данных с `KEY_MODE=user_id`:
   по 20 событий/с от трёх продюсеров, задержка обработки 20 мс, коммита — 0 мс.
   Ограничил генерацию 2400 событиями на продюсер, остановил раньше лимита.
2. Отключил автоперезапуск `consumer-1` и завершил его через `SIGKILL` под нагрузкой.
3. Проверил ребаланс, нового владельца партиции и оффсет возобновления (собрал с помощью ии из всех логов).
4. Остановил продюсеров, дождался `LAG=0` и запустил `verify`.

**Результат:** получил **1716 событий: 1683 в PostgreSQL и 33 в DLT**.
Партиция 0 перешла от `consumer-1` к `consumer-2`, обработка продолжилась
с оффсета **93** — последнего закоммиченного значения. Пропусков и нарушений
порядка не обнаружил, итоговый lag — 0, `complete=true`.
Повторных доставок в этом запуске не зафиксировал: перед аварией консьюмер
успел закоммитить последнее записанное событие. Гипотеза подтвердилась
в части восстановления и сохранности данных; дедупликацию этот опыт не проверил.

<details>
<summary>Ребаланс и оффсеты — выжимки из логов</summary>

![](screenshots/exp1_rebalance.png)

```text
Mr-Punder 2026-11-27T18:09:06.590393+00:00
Experiment 1: SIGKILL consumer-1

SIGKILL: exit=137, restart=no, restarts=0

Partition owners (before -> after):
  events/0: consumer-1 -> consumer-2
  events/1: consumer-2 -> consumer-2
  events/2: consumer-3 -> consumer-3

Log excerpts (selected fields):
  2026-11-27T18:09:06.623159226Z consumer-1 committed next_offset=93
  2026-11-27T18:09:18.670194725Z consumer-2 assigned events/0
  2026-11-27T18:09:18.719909715Z consumer-2 processing offset=93

Final Kafka CLI snapshot:
  PARTITION  COMMITTED  LOG-END  LAG
  0          285        285      0
  1          857        857      0
  2          574        574      0
```

</details>

<details>
<summary>Полный вывод verify</summary>

![](screenshots/exp1_verify.png)

```text
Mr-Punder 2026-11-27T18:09:30Z
user=producer-1-user-0 expected=58 sink=56 dlt=2 missing=0 missing_seq_first20=[] order_violations=0
user=producer-1-user-1 expected=58 sink=57 dlt=1 missing=0 missing_seq_first20=[] order_violations=0
user=producer-1-user-2 expected=58 sink=58 dlt=0 missing=0 missing_seq_first20=[] order_violations=0
user=producer-1-user-3 expected=58 sink=55 dlt=3 missing=0 missing_seq_first20=[] order_violations=0
user=producer-1-user-4 expected=58 sink=57 dlt=1 missing=0 missing_seq_first20=[] order_violations=0
user=producer-1-user-5 expected=58 sink=56 dlt=2 missing=0 missing_seq_first20=[] order_violations=0
user=producer-1-user-6 expected=58 sink=57 dlt=1 missing=0 missing_seq_first20=[] order_violations=0
user=producer-1-user-7 expected=57 sink=56 dlt=1 missing=0 missing_seq_first20=[] order_violations=0
user=producer-1-user-8 expected=57 sink=55 dlt=2 missing=0 missing_seq_first20=[] order_violations=0
user=producer-1-user-9 expected=57 sink=57 dlt=0 missing=0 missing_seq_first20=[] order_violations=0
user=producer-2-user-0 expected=57 sink=55 dlt=2 missing=0 missing_seq_first20=[] order_violations=0
user=producer-2-user-1 expected=57 sink=56 dlt=1 missing=0 missing_seq_first20=[] order_violations=0
user=producer-2-user-2 expected=57 sink=56 dlt=1 missing=0 missing_seq_first20=[] order_violations=0
user=producer-2-user-3 expected=57 sink=55 dlt=2 missing=0 missing_seq_first20=[] order_violations=0
user=producer-2-user-4 expected=57 sink=55 dlt=2 missing=0 missing_seq_first20=[] order_violations=0
user=producer-2-user-5 expected=57 sink=56 dlt=1 missing=0 missing_seq_first20=[] order_violations=0
user=producer-2-user-6 expected=56 sink=55 dlt=1 missing=0 missing_seq_first20=[] order_violations=0
user=producer-2-user-7 expected=56 sink=54 dlt=2 missing=0 missing_seq_first20=[] order_violations=0
user=producer-2-user-8 expected=56 sink=55 dlt=1 missing=0 missing_seq_first20=[] order_violations=0
user=producer-2-user-9 expected=56 sink=55 dlt=1 missing=0 missing_seq_first20=[] order_violations=0
user=producer-3-user-0 expected=58 sink=58 dlt=0 missing=0 missing_seq_first20=[] order_violations=0
user=producer-3-user-1 expected=58 sink=57 dlt=1 missing=0 missing_seq_first20=[] order_violations=0
user=producer-3-user-2 expected=58 sink=57 dlt=1 missing=0 missing_seq_first20=[] order_violations=0
user=producer-3-user-3 expected=57 sink=57 dlt=0 missing=0 missing_seq_first20=[] order_violations=0
user=producer-3-user-4 expected=57 sink=55 dlt=2 missing=0 missing_seq_first20=[] order_violations=0
user=producer-3-user-5 expected=57 sink=57 dlt=0 missing=0 missing_seq_first20=[] order_violations=0
user=producer-3-user-6 expected=57 sink=55 dlt=2 missing=0 missing_seq_first20=[] order_violations=0
user=producer-3-user-7 expected=57 sink=57 dlt=0 missing=0 missing_seq_first20=[] order_violations=0
user=producer-3-user-8 expected=57 sink=57 dlt=0 missing=0 missing_seq_first20=[] order_violations=0
user=producer-3-user-9 expected=57 sink=57 dlt=0 missing=0 missing_seq_first20=[] order_violations=0
TOTAL expected=1716 sink=1683 dlt_unique=33 dlt_records=33 duplicates_discarded=0 missing=0 invalid=0 order_violations=0 pending_producer=0 snapshot_stable=true complete=true
```

</details>

## Эксперимент 2: остановка брокеров

**Гипотеза.** После остановки одного брокера ожидаю выбор нового лидера
для его партиций и продолжение работы: двух реплик достаточно для
`acks=all` и `min.insync.replicas=2`. После остановки второго ожидаю
приостановку подтверждённой записи: одной реплики недостаточно, а кластер
также потеряет большинство контроллеров KRaft. Консьюмеры могут дочитать
доступные события, но нормальная обработка остановится. После возвращения
брокеров ожидаю восстановления без потерь и нарушений порядка.

**Порядок действий:**

1. Запустил чистый стенд с `KEY_MODE=user_id`: по 20 событий/с от трёх
   продюсеров, задержка обработки 20 мс, коммита — 0 мс. Лимит — 6000
   событий на продюсер, генерацию остановил раньше.
2. Остановил `kafka-1` через `docker compose stop`, проверил лидеров,
   синхронизированные реплики и продолжение записи и обработки.
3. Остановил `kafka-2`, проверил ошибки и изменение счётчиков событий.
4. Вернул оба брокера, дождался синхронизации всех реплик, остановил
   продюсеров и после `LAG=0` запустил `verify`.

**Результат:** после остановки `kafka-1` лидер партиции 0 сменился с 1 на 2,
у каждой партиции осталось по две синхронизированные реплики. За 8 секунд
число подтверждённых событий
выросло с 757 до 1241, записей в sink — с 631 до 1212.

После остановки `kafka-2` синхронизированная реплика каждой партиции осталась
только на брокере 3. В его логах получил
`NotEnoughReplicasException`: одной реплики недостаточно при
`min.insync.replicas=2` и `acks=all`. Также потерялось большинство KRaft.
За 25 секунд наблюдения счётчики не изменились: 1319 подтверждённых событий,
1286 записей в sink и 3 события в ожидании подтверждения.

**Неожиданно:** `consumer-2` и `consumer-3` завершились по таймауту коммита
и автоматически перезапустились по `restart: on-failure`. В гипотезе
предусмотрел остановку обработки, но не завершение процессов консьюмеров:
ошибка коммита привела к выходу из сервиса, а Compose запустил его заново.

После возвращения брокеров все три реплики синхронизировались, обработка
продолжилась. Получил **1997 событий: 1946 в PostgreSQL и 51 в DLT**.
Пропусков, отброшенных дублей и нарушений порядка не обнаружил,
итоговый lag — 0, `complete=true`. Ожидания по остановке записи
и восстановлению без потерь подтвердились.

<details>
<summary>Брокеры и обработка — выжимки из логов</summary>

![](screenshots/exp2_logs.png)

```text
Mr-Punder 2026-11-27T18:27:57.642649+00:00
Experiment 2: stop kafka-1, stop kafka-2, restart both

Kafka CLI snapshots:
  STAGE       PARTITION  LEADER  ISR
  before      0          1       1,2,3
  before      1          2       2,3,1
  before      2          3       3,1,2
  one-down    0          2       2,3
  one-down    1          2       2,3
  one-down    2          3       3,2
  two-down    0          3       3
  two-down    1          3       3
  two-down    2          3       3
  recovered   0          3       3,2,1
  recovered   1          3       3,2,1
  recovered   2          3       3,2,1

PostgreSQL snapshots:
  TIME (UTC)       STAGE          ACKNOWLEDGED  PENDING  SINK
  18:28:23.244     one-down-start 757           0        631
  18:28:31.316     one-down-end   1241          0        1212
  18:28:40.561     two-down-start 1319          3        1286
  18:29:05.917     two-down-end   1319          3        1286
  18:29:23.904     recovered-end  1992          0        1938
  18:29:25.528     final          1997          0        1946

kafka-3:
[2026-11-27 18:28:32,660] ERROR [ReplicaManager broker=3] Error processing append operation on partition orvH2KevSViv9fKX4pLFQw:events-0 (kafka.server.ReplicaManager)
org.apache.kafka.common.errors.NotEnoughReplicasException: The size of the current ISR : 1 is insufficient to satisfy the min.isr requirement of 2 for partition events-0, live replica(s) broker.id are : Set(3)
[2026-11-27 18:28:37,952] INFO [RaftManager id=3] Did not receive fetch request from the majority of the voters within 3000ms. Current fetched voters are [], and voters are [ReplicaKey(id=3, directoryId=<undefined>), ReplicaKey(id=2, directoryId=<undefined>), ReplicaKey(id=1, directoryId=<undefined>)] (org.apache.kafka.raft.LeaderState)

consumer-2:
{"time":"2026-11-27T18:29:09.659765219Z","level":"ERROR","msg":"consumer stopped with error","error":"commit failed (safe to restart): context deadline exceeded"}
{"time":"2026-11-27T18:29:09.872395332Z","level":"INFO","msg":"consumer started","pod":"consumer-2","group":"events-processor"}

consumer-3:
{"time":"2026-11-27T18:29:09.660616929Z","level":"ERROR","msg":"consumer stopped with error","error":"commit failed (safe to restart): context deadline exceeded"}
{"time":"2026-11-27T18:29:09.884193563Z","level":"INFO","msg":"consumer started","pod":"consumer-3","group":"events-processor"}

Final Kafka CLI snapshot:
  PARTITION  COMMITTED  LOG-END  LAG
  0          333        333      0
  1          999        999      0
  2          665        665      0
```

</details>

<details>
<summary>Полный вывод verify</summary>

![](screenshots/exp2_verify.png)

```text
Mr-Punder 2026-11-27T18:29:25Z
user=producer-1-user-0 expected=67 sink=65 dlt=2 missing=0 missing_seq_first20=[] order_violations=0
user=producer-1-user-1 expected=67 sink=65 dlt=2 missing=0 missing_seq_first20=[] order_violations=0
user=producer-1-user-2 expected=67 sink=67 dlt=0 missing=0 missing_seq_first20=[] order_violations=0
user=producer-1-user-3 expected=67 sink=66 dlt=1 missing=0 missing_seq_first20=[] order_violations=0
user=producer-1-user-4 expected=66 sink=63 dlt=3 missing=0 missing_seq_first20=[] order_violations=0
user=producer-1-user-5 expected=66 sink=66 dlt=0 missing=0 missing_seq_first20=[] order_violations=0
user=producer-1-user-6 expected=66 sink=62 dlt=4 missing=0 missing_seq_first20=[] order_violations=0
user=producer-1-user-7 expected=66 sink=65 dlt=1 missing=0 missing_seq_first20=[] order_violations=0
user=producer-1-user-8 expected=66 sink=66 dlt=0 missing=0 missing_seq_first20=[] order_violations=0
user=producer-1-user-9 expected=66 sink=62 dlt=4 missing=0 missing_seq_first20=[] order_violations=0
user=producer-2-user-0 expected=67 sink=64 dlt=3 missing=0 missing_seq_first20=[] order_violations=0
user=producer-2-user-1 expected=67 sink=67 dlt=0 missing=0 missing_seq_first20=[] order_violations=0
user=producer-2-user-2 expected=67 sink=64 dlt=3 missing=0 missing_seq_first20=[] order_violations=0
user=producer-2-user-3 expected=67 sink=66 dlt=1 missing=0 missing_seq_first20=[] order_violations=0
user=producer-2-user-4 expected=67 sink=67 dlt=0 missing=0 missing_seq_first20=[] order_violations=0
user=producer-2-user-5 expected=67 sink=67 dlt=0 missing=0 missing_seq_first20=[] order_violations=0
user=producer-2-user-6 expected=67 sink=65 dlt=2 missing=0 missing_seq_first20=[] order_violations=0
user=producer-2-user-7 expected=67 sink=67 dlt=0 missing=0 missing_seq_first20=[] order_violations=0
user=producer-2-user-8 expected=67 sink=64 dlt=3 missing=0 missing_seq_first20=[] order_violations=0
user=producer-2-user-9 expected=67 sink=65 dlt=2 missing=0 missing_seq_first20=[] order_violations=0
user=producer-3-user-0 expected=67 sink=64 dlt=3 missing=0 missing_seq_first20=[] order_violations=0
user=producer-3-user-1 expected=67 sink=66 dlt=1 missing=0 missing_seq_first20=[] order_violations=0
user=producer-3-user-2 expected=67 sink=67 dlt=0 missing=0 missing_seq_first20=[] order_violations=0
user=producer-3-user-3 expected=66 sink=63 dlt=3 missing=0 missing_seq_first20=[] order_violations=0
user=producer-3-user-4 expected=66 sink=63 dlt=3 missing=0 missing_seq_first20=[] order_violations=0
user=producer-3-user-5 expected=66 sink=65 dlt=1 missing=0 missing_seq_first20=[] order_violations=0
user=producer-3-user-6 expected=66 sink=62 dlt=4 missing=0 missing_seq_first20=[] order_violations=0
user=producer-3-user-7 expected=66 sink=64 dlt=2 missing=0 missing_seq_first20=[] order_violations=0
user=producer-3-user-8 expected=66 sink=66 dlt=0 missing=0 missing_seq_first20=[] order_violations=0
user=producer-3-user-9 expected=66 sink=63 dlt=3 missing=0 missing_seq_first20=[] order_violations=0
TOTAL expected=1997 sink=1946 dlt_unique=51 dlt_records=51 duplicates_discarded=0 missing=0 invalid=0 order_violations=0 pending_producer=0 snapshot_stable=true complete=true
```

</details>

## Эксперимент 3: события без ключа

**Гипотеза.** При `KEY_MODE=user_id` ожидаю сохранения порядка событий
каждого пользователя: они попадают в одну партицию и обрабатываются
последовательно. При `KEY_MODE=none` ожидаю нарушения порядка: события
одного пользователя могут попасть в разные партиции, которые консьюмеры
обрабатывают независимо. В обоих режимах ожидаю отсутствия потерь.

**Порядок действий:**

1. Выполнил два запуска на отдельных чистых стендах: сначала с
   `KEY_MODE=user_id`, затем с `KEY_MODE=none`.
2. В обоих запусках отправил по 1000 событий от трёх продюсеров:
   100 событий/с на продюсер, по 10 пользователей, обработка 20 мс,
   задержка коммита — 0 мс. Брокеры и консьюмеры не останавливал под нагрузкой.
3. Дождался завершения продюсеров и `LAG=0`, запустил `verify`.
4. Сравнил результаты и порядок записей одного пользователя в PostgreSQL.

**Результат:** с ключом получил **0 нарушений порядка**, без ключа — **1904**.
С ключом все 3000 событий учтены: 2950 в PostgreSQL и 50 в DLT;
без ключа — 2948 в PostgreSQL и 52 в DLT. В обоих запусках пропусков
и отброшенных дублей нет, итоговый lag — 0, `complete=true`.

С ключом записи каждого пользователя находились в одной партиции.
Без ключа записи всех 30 пользователей оказались в нескольких партициях.
Например, у `producer-3-user-8` событие `seq=3` было отправлено раньше
`seq=69`, но в sink сначала записалось `seq=69` из партиции 0,
а затем `seq=3` из партиции 2.

Партиции обрабатывались независимо: событие из одной очереди могло
записаться раньше более старого события из другой. Порядок внутри партиции
не задаёт общего порядка между партициями. `complete=true` означает,
что все события учтены; нарушения порядка считаются отдельно.
Гипотеза подтвердилась, неожиданных расхождений не обнаружил.

<details>
<summary>Распределение и порядок — выжимки из логов</summary>

![](screenshots/exp3_logs.png)

```text
Mr-Punder 2026-11-27T18:41:42Z
Experiment 3: KEY_MODE=user_id vs KEY_MODE=none

KEY_MODE  EXPECTED  SINK  DLT  MISSING  DUPLICATES  ORDER_VIOLATIONS  LAG
user_id   3000      2950  50   0        0           0                 0
none      3000      2948  52   0        0           1904              0

Users with sink records in multiple partitions:
  user_id: 0/30
  none: 30/30

Final Kafka CLI snapshots:
  KEY_MODE  PARTITION  COMMITTED  LOG-END  LAG
  user_id   0          500        500      0
  user_id   1          1500       1500     0
  user_id   2          1000       1000     0
  none      0          935        935      0
  none      1          1032       1032     0
  none      2          1033       1033     0

KEY_MODE=none, user=producer-3-user-8
Producer log excerpts (selected fields):
  2026-11-27T18:41:59.951740409Z seq=3 partition=2 offset=47
  2026-11-27T18:42:06.603985649Z seq=69 partition=0 offset=0

PostgreSQL rows ordered by write_id:
  WRITE_ID  SEQ  PARTITION  OFFSET  CONSUMER    WRITTEN_AT
  78        69   0          0       consumer-1  2026-11-27 18:42:06.624112+00
  93        3    2          47      consumer-3  2026-11-27 18:42:06.753873+00
```

</details>

<details>
<summary>Полный вывод verify для двух режимов</summary>

![](screenshots/exp3_verify_with_key.png)

`KEY_MODE=user_id`

```text
Mr-Punder 2026-11-27T18:41:42Z
user=producer-1-user-0 expected=100 sink=99 dlt=1 missing=0 missing_seq_first20=[] order_violations=0
user=producer-1-user-1 expected=100 sink=99 dlt=1 missing=0 missing_seq_first20=[] order_violations=0
user=producer-1-user-2 expected=100 sink=97 dlt=3 missing=0 missing_seq_first20=[] order_violations=0
user=producer-1-user-3 expected=100 sink=99 dlt=1 missing=0 missing_seq_first20=[] order_violations=0
user=producer-1-user-4 expected=100 sink=98 dlt=2 missing=0 missing_seq_first20=[] order_violations=0
user=producer-1-user-5 expected=100 sink=99 dlt=1 missing=0 missing_seq_first20=[] order_violations=0
user=producer-1-user-6 expected=100 sink=98 dlt=2 missing=0 missing_seq_first20=[] order_violations=0
user=producer-1-user-7 expected=100 sink=99 dlt=1 missing=0 missing_seq_first20=[] order_violations=0
user=producer-1-user-8 expected=100 sink=99 dlt=1 missing=0 missing_seq_first20=[] order_violations=0
user=producer-1-user-9 expected=100 sink=99 dlt=1 missing=0 missing_seq_first20=[] order_violations=0
user=producer-2-user-0 expected=100 sink=96 dlt=4 missing=0 missing_seq_first20=[] order_violations=0
user=producer-2-user-1 expected=100 sink=98 dlt=2 missing=0 missing_seq_first20=[] order_violations=0
user=producer-2-user-2 expected=100 sink=98 dlt=2 missing=0 missing_seq_first20=[] order_violations=0
user=producer-2-user-3 expected=100 sink=98 dlt=2 missing=0 missing_seq_first20=[] order_violations=0
user=producer-2-user-4 expected=100 sink=97 dlt=3 missing=0 missing_seq_first20=[] order_violations=0
user=producer-2-user-5 expected=100 sink=98 dlt=2 missing=0 missing_seq_first20=[] order_violations=0
user=producer-2-user-6 expected=100 sink=100 dlt=0 missing=0 missing_seq_first20=[] order_violations=0
user=producer-2-user-7 expected=100 sink=99 dlt=1 missing=0 missing_seq_first20=[] order_violations=0
user=producer-2-user-8 expected=100 sink=98 dlt=2 missing=0 missing_seq_first20=[] order_violations=0
user=producer-2-user-9 expected=100 sink=99 dlt=1 missing=0 missing_seq_first20=[] order_violations=0
user=producer-3-user-0 expected=100 sink=100 dlt=0 missing=0 missing_seq_first20=[] order_violations=0
user=producer-3-user-1 expected=100 sink=99 dlt=1 missing=0 missing_seq_first20=[] order_violations=0
user=producer-3-user-2 expected=100 sink=98 dlt=2 missing=0 missing_seq_first20=[] order_violations=0
user=producer-3-user-3 expected=100 sink=97 dlt=3 missing=0 missing_seq_first20=[] order_violations=0
user=producer-3-user-4 expected=100 sink=98 dlt=2 missing=0 missing_seq_first20=[] order_violations=0
user=producer-3-user-5 expected=100 sink=98 dlt=2 missing=0 missing_seq_first20=[] order_violations=0
user=producer-3-user-6 expected=100 sink=99 dlt=1 missing=0 missing_seq_first20=[] order_violations=0
user=producer-3-user-7 expected=100 sink=98 dlt=2 missing=0 missing_seq_first20=[] order_violations=0
user=producer-3-user-8 expected=100 sink=99 dlt=1 missing=0 missing_seq_first20=[] order_violations=0
user=producer-3-user-9 expected=100 sink=97 dlt=3 missing=0 missing_seq_first20=[] order_violations=0
TOTAL expected=3000 sink=2950 dlt_unique=50 dlt_records=50 duplicates_discarded=0 missing=0 invalid=0 order_violations=0 pending_producer=0 snapshot_stable=true complete=true
```

![](screenshots/exp_3_verify_withOUT_key.png)

`KEY_MODE=none`

```text
Mr-Punder 2026-11-27T18:42:34Z
user=producer-1-user-0 expected=100 sink=98 dlt=2 missing=0 missing_seq_first20=[] order_violations=64
user=producer-1-user-1 expected=100 sink=100 dlt=0 missing=0 missing_seq_first20=[] order_violations=66
user=producer-1-user-2 expected=100 sink=100 dlt=0 missing=0 missing_seq_first20=[] order_violations=66
user=producer-1-user-3 expected=100 sink=97 dlt=3 missing=0 missing_seq_first20=[] order_violations=64
user=producer-1-user-4 expected=100 sink=93 dlt=7 missing=0 missing_seq_first20=[] order_violations=60
user=producer-1-user-5 expected=100 sink=100 dlt=0 missing=0 missing_seq_first20=[] order_violations=66
user=producer-1-user-6 expected=100 sink=99 dlt=1 missing=0 missing_seq_first20=[] order_violations=65
user=producer-1-user-7 expected=100 sink=98 dlt=2 missing=0 missing_seq_first20=[] order_violations=66
user=producer-1-user-8 expected=100 sink=100 dlt=0 missing=0 missing_seq_first20=[] order_violations=66
user=producer-1-user-9 expected=100 sink=99 dlt=1 missing=0 missing_seq_first20=[] order_violations=65
user=producer-2-user-0 expected=100 sink=99 dlt=1 missing=0 missing_seq_first20=[] order_violations=63
user=producer-2-user-1 expected=100 sink=98 dlt=2 missing=0 missing_seq_first20=[] order_violations=61
user=producer-2-user-2 expected=100 sink=99 dlt=1 missing=0 missing_seq_first20=[] order_violations=61
user=producer-2-user-3 expected=100 sink=98 dlt=2 missing=0 missing_seq_first20=[] order_violations=60
user=producer-2-user-4 expected=100 sink=100 dlt=0 missing=0 missing_seq_first20=[] order_violations=62
user=producer-2-user-5 expected=100 sink=100 dlt=0 missing=0 missing_seq_first20=[] order_violations=62
user=producer-2-user-6 expected=100 sink=100 dlt=0 missing=0 missing_seq_first20=[] order_violations=61
user=producer-2-user-7 expected=100 sink=95 dlt=5 missing=0 missing_seq_first20=[] order_violations=57
user=producer-2-user-8 expected=100 sink=98 dlt=2 missing=0 missing_seq_first20=[] order_violations=61
user=producer-2-user-9 expected=100 sink=98 dlt=2 missing=0 missing_seq_first20=[] order_violations=61
user=producer-3-user-0 expected=100 sink=98 dlt=2 missing=0 missing_seq_first20=[] order_violations=66
user=producer-3-user-1 expected=100 sink=100 dlt=0 missing=0 missing_seq_first20=[] order_violations=66
user=producer-3-user-2 expected=100 sink=96 dlt=4 missing=0 missing_seq_first20=[] order_violations=64
user=producer-3-user-3 expected=100 sink=100 dlt=0 missing=0 missing_seq_first20=[] order_violations=66
user=producer-3-user-4 expected=100 sink=100 dlt=0 missing=0 missing_seq_first20=[] order_violations=66
user=producer-3-user-5 expected=100 sink=98 dlt=2 missing=0 missing_seq_first20=[] order_violations=64
user=producer-3-user-6 expected=100 sink=96 dlt=4 missing=0 missing_seq_first20=[] order_violations=62
user=producer-3-user-7 expected=100 sink=95 dlt=5 missing=0 missing_seq_first20=[] order_violations=64
user=producer-3-user-8 expected=100 sink=97 dlt=3 missing=0 missing_seq_first20=[] order_violations=64
user=producer-3-user-9 expected=100 sink=99 dlt=1 missing=0 missing_seq_first20=[] order_violations=65
TOTAL expected=3000 sink=2948 dlt_unique=52 dlt_records=52 duplicates_discarded=0 missing=0 invalid=0 order_violations=1904 pending_producer=0 snapshot_stable=true complete=true
```

</details>
