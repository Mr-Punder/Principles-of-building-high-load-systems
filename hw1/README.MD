# HW1 — мониторинг HTTP-ручек

Запуск из корня репозиторияx

```bash
cd hw1
docker compose up -d --build
```

[Открыть дашборд в Grafana](http://localhost:3000/d/notes-http). Нагрузка запускается автоматически и повторяется каждые три минуты.

![Дашборд под нагрузкой](screenshots/dashboard.png)

Остановк

```bash
docker compose down
```
