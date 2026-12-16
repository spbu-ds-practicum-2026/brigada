# Проверка Feed Service

Матрица относится к [плану тестирования](../../docs/testplan.md) на коммите `531d462`. Выполняйте команды из каталога сервиса после установки requirements-test.txt.

```bash
python -m pytest -q -rs --junitxml=data/report.xml
python -m pytest -v -s tests/test_saga.py -k 'crash_and_restart or late_response'
python -m pytest -v -s tests/test_saga.py -k compensation_during_sync --log-cli-level=INFO
python -m pytest -v tests/test_replication.py -k outage_and_background_sync
```

## Границы проверки

В локальном прогоне 41 тест прошёл, один пропущен. Пропущен `test_live_node_contract` для обновлённых Storage Node. Docker-образ отдельно проверен запуском Uvicorn и запросами GET /health, /feed, /openapi.json с ответом 200. Общесистемного прогона не было.

В каждом тесте новая временная SQLite. HTTP к Feed выполняется через ASGITransport. Вызовы Storage проходят через клиент httpx и MockTransport с состоянием трёх узлов в [conftest.py](tests/conftest.py). Управление отказами и задержками доступно только внутри тестов. [crash.py](tests/crash.py) вызывает os._exit(73) в дочернем процессе, сохранив снимок имитации узлов. Родитель проверяет код выхода, состояние БД, число физических копий в модели, запускает новый экземпляр Feed на той же БД и ждёт Recovery Worker. Это проверяет реальный аварийный выход процесса с SQLite. Устойчивость SQLite самих узлов требует отдельного стенда.

## Покрытие по именам pytest

| Сценарий | Тест или параметр | DoD и граница |
|---|---|---|
| INT-REP-01 | test_sha256_processes | 10–11, эталонные пары и два отдельных запуска Python |
| INT-REP-02, INT-IDEM-01/02 | test_two_copies_and_replays, test_concurrent_requests, test_pending_comment_after_restart | 3, 14, два автора, конфликты ключа и повтор после перезапуска |
| INT-REP-03/04 | test_both_down, test_deadline, test_contract_is_not_outage, test_outage_and_background_sync | 10, таймауты и ошибки контракта |
| INT-REP-05/07/08, часть E2E-4 | test_outage_and_background_sync[primary/replica], test_lost_response_and_failed_repair, test_repair_without_log | 10–11, три MISSING и фоновая сверка без чтений |
| INT-REP-06 | test_read_repair_and_union, test_comment_before_parent_sync, test_partial_comment_not_silently_lost, test_read_overlaps_new_comment | 10–11, объединение, сортировка, полнота |
| INT-SAGA-01/02/03/04 | test_crash_and_restart с pending, primary_saved, before_index, indexed | 13, отложенное завершение |
| INT-SAGA-05/06/07/13 | test_cancel_contract_and_tombstone, test_compensation_during_sync, test_published_cancel | 15, коды и тела, оба DELETE, сбой и повтор |
| INT-SAGA-08 | test_worker_and_request, test_atomic_claim_threads, test_concurrent_requests | 13–14, параллельный захват и 202 |
| INT-SAGA-09 | test_published_cancel, test_outage_and_background_sync | 15, запрет отмены после публикации |
| INT-SAGA-10 | test_crash_and_restart с primary_ack, replica_ack, delete_ack | 13, 15, удалённая операция до локальной фиксации |
| INT-SAGA-11, часть E2E-2 | test_pages_and_visibility, test_bad_cursor | 4, 13, страницы 20/20/1 при одинаковом времени, скрытый индекс и прямые запросы. Отказ в лайке проверяется на Gateway |
| INT-SAGA-12 | test_late_response с новым владельцем и без, test_expiry_rolls_back_index, test_delayed_put_after_cancel | 13, 15, откат при истечении lease и поздний PUT к имитации |
| INT-SAGA-14 | test_compensation_during_sync, test_worker_and_request, test_outage_and_background_sync, test_delayed_put_after_cancel | 13, 15, сверка при доступном источнике в COMPENSATING, PENDING, PUBLISHED и после отмены |
| Валидация, содержание E2E-1/3 | test_validation, test_two_copies_and_replays | 3, длины и выдача объектов |
| Контракт узла, часть INT-SAGA-12 | test_live_node_contract, запуск по [инструкции](STORAGE_NODE_INTEGRATION.md) | 15, отдельно проверить перезапуск реального узла и гонки |

DoD 1 требует запуска всего проекта. DoD 2, 5–9, 12, INT-EVT, INT-LIKE, пользовательские E2E и проверка безопасности сессий относятся к общему стенду и другим компонентам. Feed не зависит от Stats Service. Проверка таймаута статистики выполняется через Gateway. Оценивать дополнительные баллы за Saga по локальным тестам нельзя.

## Что показать на защите

Вместо изменения базы на работающем стенде смотрите её в режиме чтения. Для запуска через Python с путём по умолчанию выполните следующую команду. В контейнере используйте `docker compose exec feed` и путь `/data/feed.db`.

```bash
python - <<'PY'
import sqlite3
db = sqlite3.connect("file:data/feed.db?mode=ro", uri=True)
db.row_factory = sqlite3.Row
for fields, table in [
    ("postId,clientOpId,status,primaryNode,replicaNode,primarySaved,replicaSaved,missingNode,feedIndexed,leaseVersion,leaseUntil", "post_publication"),
    ("postId,createdAt", "feed_index"),
    ("clientOpId,objectId,postId,status", "comment_operations"),
    ("objectType,objectId,postId,targetNode,status", "replication_log"),
]:
    for row in db.execute(f"SELECT {fields} FROM {table}"):
        print(table, dict(row))
PY
```

1. Выберите primary_ack в выводе аварийного теста. Объясните, почему есть одна копия при нулевых флагах, как сохраняется postId и почему повтор PUT безопасен.
2. Сравните продолжение PENDING с компенсацией. При отмене нужны два DELETE, даже когда один флаг равен нулю. Проверьте, почему старая версия lease не меняет Feed DB и почему постоянная отметка нужна ещё и на каждом узле.
3. В INT-REP-08 сопоставьте флаги, номер узла и три MISSING с последующими REPAIRED. Отдельно покажите невозможность восстановления из единственной недоступной копии.
4. Объясните, почему фильтрация PUBLISHED должна предшествовать LIMIT, а граница страницы включает и время, и уникальный ID.
