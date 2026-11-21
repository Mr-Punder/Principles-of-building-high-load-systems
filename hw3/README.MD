# Домашнее задание 3: Kafka

## Этап 1 — инфраструктура

Три брокера Apache Kafka 4.1.2 в режиме KRaft, отдельный одноразовый
сервис создания топиков и PostgreSQL 17 для результатов обработки.
Каждый узел Kafka совмещает роли брокера и контроллера. ZooKeeper не нужен.
JVM heap каждого брокера ограничен 512 MiB.

Это первый этап работы. Продюсеры, консьюмеры, `verify` и результаты
экспериментов будут добавлены следующими коммитами.

### Запуск через Colima

Команды ниже выполняются из каталога `hw3`.
Нужны Docker CLI, Docker Compose v2 и запущенная Colima.

```sh
colima status
# Если Colima ещё не запущена:
colima start --cpu 4 --memory 8
docker context use colima

docker compose config --quiet
docker compose up -d
docker compose ps -a
docker compose logs init-topics
```

Первый запуск скачивает образы. `init-topics` ждёт готовности всех трёх
брокеров, создаёт топики и завершается с кодом 0. Повторный запуск безопасен:
используется `--if-not-exists`. Автоматическое создание топиков брокерами
отключено. Изменение параметров существующих топиков этим сервисом
не выполняется.

### Топики и подключения

- `events`: 3 партиции, replication factor 3, `min.insync.replicas=2`.
- `events.dlt`: 3 партиции, replication factor 3, `min.insync.replicas=2`.
- Внутри Compose: `kafka-1:9092,kafka-2:9092,kafka-3:9092`.
- С хоста: `localhost:19092,localhost:29092,localhost:39092`.

Внутренние и внешние подключения используют разные listeners и
`advertised.listeners`. Внешние порты доступны только на loopback хоста.
Стенд использует PLAINTEXT и предназначен для локальной учебной работы.

Проверка партиций, реплик, лидеров и ISR:

```sh
docker compose exec kafka-1 /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server kafka-1:9092 --describe --topic events
docker compose exec kafka-1 /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server kafka-1:9092 --describe --topic events.dlt
```

Если Kafka CLI установлена на хосте, внешний listener можно проверить так:

```sh
kafka-topics.sh --bootstrap-server localhost:19092 --describe --topic events
```

### Хранилище

PostgreSQL доступен приложениям внутри Compose по адресу `postgres:5432`.
Учебные имя пользователя и пароль — `lab`, база — `events`.
При первом запуске `db/init.sql` создаёт:

- `generated_events` — журнал ожидаемых событий с уникальными `event_id`
  и `(user_id, seq)`, чтобы обнаруживать в том числе потерю конца потока;
- `processed_events` — результаты обработки, метаданные Kafka и идентификатор
  консьюмера; уникальность `event_id` обеспечивает дедупликацию;
- `duplicate_counts` — счётчики попыток повторной записи.

```sh
docker compose exec postgres psql -U lab -d events -c '\dt'
```

Данные Kafka и PostgreSQL сохраняются в отдельных именованных volumes.
SQL-инициализация выполняется только для пустого volume PostgreSQL.

### Остановка

```sh
docker compose stop
# Удалить контейнеры и сеть, сохранив данные:
docker compose down
```

После остановки двух совмещённых узлов теряется также большинство
контроллеров KRaft. Это нужно учитывать в будущем эксперименте:
поведение определяется и `min.insync.replicas=2`, и доступностью
кворума метаданных.

### Источники

- [Официальный пример Kafka с тремя совмещёнными узлами KRaft](https://github.com/apache/kafka/blob/trunk/docker/examples/docker-compose-files/cluster/combined/plaintext/docker-compose.yml).
- [Официальный Docker-образ Kafka](https://kafka.apache.org/41/getting-started/docker/).
