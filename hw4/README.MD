# Домашняя работа 4

</details>

<details>
<summary>размещение файлов</summary>

![alt text](image-6.png)

</details>

</details>

<details>
<summary>Счётчики MapReduce при обработке одного файла без combiner и с ним</summary>

![Комабйнер](image-7.png)

</details>

**Эксперимент с остановкой DataNode**
Гипотеза: Ожидаю, что после остановки одного DataNode у каждого из семи блоков останутся две доступные реплики. Файл смогу прочитать целиком и обработать через MapReduce. После возвращения снова должно быть по три реплики каждого блока.

<details>
<summary>Результаты</summary>

Первые две строчки - до отключения
У всех блоков есть все 3 релпиуи и все блоки доступны

Потом 2 строчки состояние после откллючения.
у каждого из 7 блоков не хватает реплик, но при этом все 3 доступны на чтение

Дальше идут результаты работы, по которым видно, что все работает номрально

В конце доступность послзе возварта ноды

![греп строк из лога скрипта](image-9.png)

</details>

# ClickHouse

запуск

``` bash
docker compose up -d clickhouse
```

<details>
<summary>число событий по event_type и toStartOfHour(event_time)</summary>

![результат](image-3.png)

</details>

<details>
<summary>топ-10 пользователей по сумме amount среди purchase</summary>

![результат](image-4.png)

</details>

<details>
<summary>quantiles(0.5, 0.9, 0.99)(amount) по странам.</summary>

![результат](image-5.png)

</details>

## Redis: рейтинг игроков

выбрал рейтинг игроков.
Задал лимит памяти 128 МиБ и политику `noeviction`, так при нехватке памяти Redis отклонит запись, но рейтинг сохранится. Удлаять ключ, так как он один - нельзя.

Запуск
Из каталога `hw4`:

```bash
docker compose up -d --wait redis
docker compose exec -T redis redis-cli CONFIG GET appendonly appendfsync maxmemory maxmemory-policy
docker compose run --rm --build leaderboard
```

<details>
<summary>Настройки редис</summary>

![настройки](image.png)

</details>

Go-сервис очищает ключ `hw4:leaderboard` и запускает две горутины. Каждая проводит пять раундов для одних и тех же 1000 игроков.
В каждом раунде игрок с номером N получает N очков через `ZADD INCR`.
После 10 000 обновлений сервис проверяет число игроков и все места в топ-10 через `ZCARD` и `ZREVRANGE`, затем выводит время и рейтинг.

<details>
<summary>Результаты</summary>

![результаты](image-1.png)

</details>

Проверка сохранности рейтинга после перезапуска редиса:

```bash
docker compose restart redis
docker compose up -d --wait redis
docker compose exec -T redis redis-cli ZREVRANGE hw4:leaderboard 0 9 WITHSCORES
docker compose stop redis
```

<details>
<summary>Результаты</summary>

![результаты после перезагрузки](image-2.png)

</details>
