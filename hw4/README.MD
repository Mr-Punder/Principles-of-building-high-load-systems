# Домашняя работа 4

## Redis: рейтинг игроков

выбрал рейтинг игроков.
Задал лимит памяти 128 МиБ и политику `noeviction`, так при нехватке памяти Redis отклонит запись, но рейтинг сохранится. Удлаять ключ, так как он один -нельзя.

Из каталога `hw4`:

```bash
docker compose up -d --wait redis
docker compose exec -T redis redis-cli CONFIG GET appendonly appendfsync maxmemory maxmemory-policy
docker compose run --rm --build leaderboard
```

Go-сервис очищает ключ `hw4:leaderboard` и запускает две горутины. Каждая проводит пять раундов для одних и тех же 1000 игроков.
В каждом раунде игрок с номером N получает N очков через `ZADD INCR`.
После 10 000 обновлений сервис проверяет число игроков и все места в топ-10 через `ZCARD` и `ZREVRANGE`, затем выводит время и рейтинг.

Проверка сохранности рейтинга после перезапуска:

```bash
docker compose restart redis
docker compose up -d --wait redis
docker compose exec -T redis redis-cli ZREVRANGE hw4:leaderboard 0 9 WITHSCORES
docker compose stop redis
```
