# Общий Docker Compose

## Состав стенда

| Контейнер | Внутренний адрес | Постоянный том |
|---|---|---|
| gateway | gateway:8000 | gateway_data |
| feed | feed:8100 | feed_data |
| storage1 | storage1:8000 | node1_data |
| storage2 | storage2:8000 | node2_data |
| storage3 | storage3:8000 | node3_data |
| rabbitmq | rabbitmq:5672 | rabbitmq_data |
| stats | stats:8000 | stats_data |

Клиентское веб-приложение поставляется вместе с Gateway. У всех семи контейнеров есть собственные проверки готовности. Вне сети Compose доступен порт Gateway на интерфейсе localhost. У RabbitMQ фиксирован hostname; его данные и базы каждого компонента сохраняются в отдельных именованных томах.

## 1. Запуск на Mac

Откройте Docker Desktop и дождитесь запуска Docker Engine. Из корня репозитория выполните:

```bash
docker compose version
docker compose config --quiet
docker compose up -d --build --wait --wait-timeout 180
docker compose ps
```

Первая сборка может занять несколько минут. Откройте http://localhost:8000/ в браузере.

При занятом порте можно сделать `export MINIFEED_PORT=8008` перед запуском. В таком случае веб-интерфейс доступен по http://localhost:8008/.

## 2. Проверка связности и доставки событий

```bash
python3 scripts/smoke_compose.py
docker compose logs --tail=80 gateway stats
```

Сценарий создает тестовых пользователей, публикует пост с комментарием, проверяет повтор запроса и два отдельных открытия поста, ставит и снимает лайк. Счетчики читаются через общую ленту; она не создает события просмотра. Если брокер или обработчик действительно не работает, тест не получит нужные счетчики и завершится с ошибкой.

## 3. Изолированное окружение демонстрации

Для тестов с отказами используйте отдельное имя проекта. Оно создает отдельные контейнеры, сеть и тома. Чтобы параллельно не конфликтовать с основным стендом:

```bash
export MINIFEED_PORT=8008
export RABBITMQ_UI_PORT=15673
docker compose -p minifeed-demo -f compose.yaml -f compose.demo.yaml config --quiet
docker compose -p minifeed-demo -f compose.yaml -f compose.demo.yaml up -d --build --wait --wait-timeout 180
python3 scripts/smoke_compose.py
```

Клиент находится на http://localhost:8008/, панель RabbitMQ на http://localhost:15673/ (учебные логин/пароль: minifeed/minifeed).

Дополнение `compose.demo.yaml` разрешает тестовую подачу событий в Stats из внутренней сети, открывает локальную панель RabbitMQ и задает одноразовый файл-триггер failpoint в Gateway. В Gateway нет публичного маршрута к тестовому API Stats.

## 4. Остановка и восстановление компонентов

В каждой команде ниже используется тот же проект и те же файлы конфигурации, что при запуске демо:

```bash
docker compose -p minifeed-demo -f compose.yaml -f compose.demo.yaml stop stats
docker compose -p minifeed-demo -f compose.yaml -f compose.demo.yaml start stats

docker compose -p minifeed-demo -f compose.yaml -f compose.demo.yaml stop rabbitmq
docker compose -p minifeed-demo -f compose.yaml -f compose.demo.yaml start rabbitmq
```

Аналогично можно остановить один выбранный узел хранения (`storage1`, `storage2` или `storage3`). Для проверки отказа реплики выбирайте именно узел с копией тестового поста. Для журналов и сверки состояния используйте SQL-запросы в режиме чтения из инструкций Feed Service.

Проверка сбоя отправителя после подтверждения RabbitMQ предусмотрена в Gateway. Перед созданием файла-триггера дождитесь обработки существующего outbox и убедитесь, что остался только тестовый пользовательский сценарий:

```bash
docker compose -p minifeed-demo -f compose.yaml -f compose.demo.yaml exec -T gateway python -c "from pathlib import Path; Path('/data/fail-after-confirm').touch()"
```

Затем откройте выбранный пост. После подтверждения брокером Gateway аварийно завершится (код 75). Посмотрите логи и перезапустите только Gateway:

```bash
docker compose -p minifeed-demo -f compose.yaml -f compose.demo.yaml logs --tail=60 gateway
docker compose -p minifeed-demo -f compose.yaml -f compose.demo.yaml start gateway
```

При сохраненном томе Gateway повторно отправит то же событие с прежним eventId. Итоговый счетчик должен увеличиться один раз. Подробный сценарий и критерии находятся в INT-EVT-07 плана тестирования.

## 5. Диагностика

```bash
docker compose -p minifeed-demo -f compose.yaml -f compose.demo.yaml ps
docker compose -p minifeed-demo -f compose.yaml -f compose.demo.yaml logs --tail=100 gateway feed stats rabbitmq
docker compose -p minifeed-demo -f compose.yaml -f compose.demo.yaml exec -T rabbitmq rabbitmqctl list_queues name messages messages_ready messages_unacknowledged
```

Для просмотра счетчиков отдельного поста через внутренний API Stats можно выполнить `docker compose exec -T stats python -c "import urllib.request; print(urllib.request.urlopen('http://127.0.0.1:8000/stats/POST_ID').read().decode())"`, указав то же имя проекта и файлы Compose. Вместо POST_ID подставьте идентификатор тестового поста.

## 6. Остановка

```bash
docker compose -p minifeed-demo -f compose.yaml -f compose.demo.yaml down
unset MINIFEED_PORT RABBITMQ_UI_PORT
```

Тома сохраняются. При повторном запуске приложения и базы данных используют прежние данные. Для нового чистого демо задайте новое имя проекта, не удаляя существующие тома.
