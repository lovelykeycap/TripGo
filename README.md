# TripGo

Сервис поездок с HTTP, gRPC, PostgreSQL и Kafka.

| Метод | Путь                            | Назначение                                |
| ----- | ------------------------------- | ----------------------------------------- |
| POST  | `/api/v1/trips`                 | Создать поездку                           |
| GET   | `/api/v1/trips/{tripId}`        | Получить поездку                          |
| POST  | `/api/v1/trips/{tripId}/finish` | Завершить поездку                         |
| POST  | `/api/v1/trips/{tripId}/positions` | Сохранить координату |
| GET   | `/api/v1/trips/{tripId}/positions` | Получить маршрут |
| GET   | `/health`                       | Проверить, что процесс работает           |
| GET   | `/ready`                        | Проверить доступность БД: `200` или `503` |

## Запуск

Из корня репозитория выполните команды ниже. Для запуска нужны Go 1.26.3 или новее,
Docker, `make` и [tripgoctl](https://github.com/course-go-autumn-2026/course-infra).

```sh
tripgoctl cluster start
tripgoctl environment start
tripgoctl connect
```

`tripgoctl` создаёт `.env` с адресами компонентов текущего окружения.
`make run` загружает значения из `.env.example`, затем из `.env` и сохраняет
приоритет переменных, уже экспортированных в окружении. Дописывать настройки
в сгенерированный `.env` не нужно.

```sh
make migrate
make run
```

При запуске сервис проверяет доступность PostgreSQL. По `SIGINT` или `SIGTERM`
он закрывает подписки gRPC и завершает текущие запросы и обработку команд в
пределах `SHUTDOWN_TIMEOUT`. Остановите окружение через `tripgoctl environment stop`.

## Переменные окружения

Go-программа читает переменные окружения. Загрузку файлов выполняет Makefile.
При запуске через `make run` приоритет такой: окружение → `.env` → `.env.example`.
Миграции и интеграционные тесты берут `DATABASE_URL` из окружения или `.env`,
причём окружение имеет приоритет. При прямом запуске бинарного файла все
настройки нужно передать через окружение.

| Переменная                    | Значение из `.env.example`                              | Назначение                             |
| ----------------------------- | ------------------------------------------------------- | -------------------------------------- |
| `HTTP_ADDR`                   | `:8080`                                                 | Адрес HTTP-сервера                     |
| `HTTP_READ_TIMEOUT`           | `15s`                                                   | Таймаут чтения запроса                 |
| `HTTP_READ_HEADER_TIMEOUT`    | `5s`                                                    | Таймаут чтения заголовков              |
| `HTTP_WRITE_TIMEOUT`          | `15s`                                                   | Таймаут записи ответа                  |
| `HTTP_IDLE_TIMEOUT`           | `60s`                                                   | Таймаут простоя соединения             |
| `LOG_LEVEL`                   | `info`                                                  | Уровень логирования                    |
| `SHUTDOWN_TIMEOUT`            | `10s`                                                   | Общий бюджет остановки                 |
| `DATABASE_URL`                | Из `.env`, созданного `tripgoctl`                       | Адрес и параметры подключения к БД     |
| `DATABASE_MAX_CONNS`          | `10`                                                    | Максимум соединений пула               |
| `DATABASE_MIN_CONNS`          | `2`                                                     | Минимум соединений пула                |
| `DATABASE_MAX_CONN_LIFETIME`  | `30m`                                                   | Максимальное время жизни соединения    |
| `DATABASE_CONNECT_TIMEOUT`    | `5s`                                                    | Таймаут подключения к БД               |
| `DATABASE_QUERY_TIMEOUT`      | `3s`                                                    | Таймаут запросов и транзакций          |
| `OTEL_SERVICE_NAME`           | `trip-service`                                          | Имя сервиса в телеметрии               |
| `OTEL_EXPORTER_OTLP_ENDPOINT` | Из `.env`, созданного `tripgoctl`                       | Адрес коллектора                       |
| `OTEL_EXPORTER_OTLP_PROTOCOL` | `http/protobuf`                                         | Протокол экспорта трейсов и метрик     |
| `OTEL_RESOURCE_ATTRIBUTES`    | `service.namespace=tripgo,deployment.environment=local` | Атрибуты ресурса                       |
| `OTEL_TRACES_SAMPLER`         | `parentbased_always_on`                                 | Правило сэмплирования трейсов          |
| `OTEL_EXPORTER_OTLP_TIMEOUT`  | `3000`                                                  | Таймаут экспорта, миллисекунды         |
| `OTEL_METRIC_EXPORT_INTERVAL` | `5000`                                                  | Интервал экспорта метрик, миллисекунды |
| `OTEL_METRIC_EXPORT_TIMEOUT`  | `5000`                                                  | Таймаут экспорта метрик, миллисекунды  |

`service.version` определяется по метаданным Go-сборки. Настройки Kafka и gRPC
собраны в блоке ЛР4 файла [`.env.example`](.env.example).

## Опрос устаревших поездок

Для опроса я использую схему «сканер → очередь → воркеры → Push Service».
Сканер ищет активные поездки по `last_position_at`. Пока координат нет,
он считает время от `started_at`. Воркеры отправляют `REQUEST_POSITION`
водителям. Сохранённая координата отменяет ожидающую задачу.
Я удалил HTTP-реализацию Push-гейтвея и использую один gRPC-клиент для всех вызовов.

| Переменная | Значение | Назначение |
| --- | --- | --- |
| `POSITION_CHECK_INTERVAL` | `30s` | Интервал обхода |
| `POSITION_STALE_AFTER` | `60s` | Через сколько времени без координат запрашивать позицию |
| `POSITION_QUEUE_SIZE` | `100` | Вместимость очереди |
| `POSITION_WORKERS` | `4` | Число воркеров |
| `PUSH_GRPC_ADDR` | Из `.env`, созданного `tripgoctl` | Адрес gRPC-сервера Push Service |
| `PUSH_REQUEST_TIMEOUT` | `1s` | Таймаут одного запроса |
| `SHUTDOWN_TIMEOUT` | `10s` | Общий бюджет остановки HTTP и разбора очереди |

Если очередь заполнена, я пропускаю задачу, увеличиваю
`tripgo.stale_checks{result="dropped"}` и пишу `Warn`. Если поездка остаётся
активной и без свежих координат, сканер снова найдёт её на следующем тике.

## gRPC

`tripgo.trip.v1.TripService` слушает `GRPC_ADDR` (`:9091`). Включены health check и reflection.
Контракт находится в [`trip_service.proto`](contracts/proto/trip/v1/trip_service.proto).

| Метод | Назначение |
| --- | --- |
| `CreateTrip` | Создать поездку |
| `GetTrip` | Получить поездку |
| `FinishTrip` | Завершить поездку |
| `AddPosition` | Сохранить координату |
| `ListPositions` | Получить маршрут |
| `WatchTripPositions` | Получать новые координаты активной поездки |

| Ошибка | gRPC | HTTP |
| --- | --- | --- |
| Ошибка валидации | `INVALID_ARGUMENT` | `400` |
| `ErrTripNotFound` | `NOT_FOUND` | `404` |
| `ErrTripCompleted` | `FAILED_PRECONDITION` | `409` |
| `ErrDriverBusy` | `ALREADY_EXISTS` | `409` |
| Переполнение буфера или таймаут записи в поток | `RESOURCE_EXHAUSTED` | — |
| Новая подписка при остановке сервиса | `UNAVAILABLE` | — |
| Внутренняя ошибка | `INTERNAL` | `500` |

## Kafka

| Топик | Сообщение | Ключ | Заголовки |
| --- | --- | --- | --- |
| `trip.events.v1` | `trip.completed` | `trip_id` | `event_type`, `event_id`, `content-type: application/json` |
| `trip.commands.v1` | `CreateTripCommand` | `driver_id` | `content-type: application/json` |
| `trip.commands.v1.dlq` | Исходная команда | Исходный ключ | Исходные заголовки и `dlq.reason`, `dlq.error`, `dlq.original_topic`, `dlq.original_partition`, `dlq.original_offset`, `dlq.occurred_at` |

Producer пишет контекст трейса в `traceparent` и передаёт `tracestate`, если он задан.
Примеры JSON лежат в [контрактах событий](contracts/events/README.md).

В группе `trip-service` я коммичу оффсет после коммита поездки и `command_id`,
распознавания дубля или подтверждения записи в DLQ. Если обработка команды
вернула ошибку, я отправляю исходное сообщение в DLQ. При сбое Kafka повторяю
только запись в DLQ или коммит оффсета. Затронутая партиция ждёт подтверждения,
остальные продолжают работу. Если Kafka записала сообщение в DLQ, а ответ
потерялся, повторная отправка может создать дубль в DLQ.

Я публикую `trip.completed` после коммита завершённой поездки. Сбой между
коммитом БД и подтверждением Kafka может привести к потере события. При ошибке
публикации клиент получает завершённую поездку (`200` по HTTP, `OK` по gRPC),
а сервис пишет ошибку в лог и увеличивает `tripgo.events.published{result="error"}`.

## Проверка и генерация

```sh
make build
make lint
make test
make generate
make migrate-validate
make migrate-status
```

`make test` запускает unit-тесты с `-race -count=2`, измеряет покрытие
`internal/domain/...` и `internal/usecase/...` и печатает итог в строке `total`.
По условию итоговое покрытие этих пакетов должно быть не ниже 50%.
Профиль покрытия хранится во временном файле и удаляется после команды.

Для интеграционных тестов нужны Redpanda и PostgreSQL с применёнными миграциями.

```sh
tripgoctl environment start
make migrate
make test-integration
```

`make test-integration` проверяет репозитории и обработку команд Kafka с
`-tags=integration -race -count=2`.

Для обновления только моков выполните:

```sh
go generate ./internal/usecase/... ./internal/http/... ./internal/grpc/... ./internal/consumer/...
```

Команды `go:generate` находятся в `contract.go`. `mockgen` записывает моки
в соседние `mocks_test.go`; эти файлы хранятся в репозитории.

`make generate` обновляет OpenAPI-код, моки и Go-код из protobuf. Для генерации
нужен `protoc`.
`make migrate-down` откатывает одну миграцию; `make migrate` применяет недостающие.

## Архитектура

| Пакет                                       | Назначение                                                    |
| ------------------------------------------- | ------------------------------------------------------------- |
| `cmd/trip-service`                          | Читает конфигурацию, настраивает логгер и запускает контейнер |
| `internal/container`                        | Создаёт и связывает зависимости, управляет остановкой         |
| `internal/domain/trip`                      | Модель поездки, валидация, переход `Finish` и доменные ошибки |
| `internal/usecase/trip/{create,get,finish}` | Сценарии работы с поездкой через интерфейсы зависимостей      |
| `internal/http`                             | Роутер, middleware и отдельный пакет для каждой ручки         |
| `internal/http/domainerror`                 | Единый перевод доменных ошибок в `Problem`                    |
| `internal/grpc` | gRPC-сервер, адаптеры и маппинг ошибок |
| `internal/consumer/tripcommands` | Обработка команд Kafka и ручной коммит оффсетов |
| `internal/repository`                       | SQL-запросы и преобразование данных PostgreSQL                |
| `internal/infra`                            | Пул БД, менеджер транзакций, OpenTelemetry и обработчик slog  |
| `internal/generated`                        | Код из OpenAPI и protobuf |

Домен не знает про инфраструктуру. Юзкейсы используют домен и интерфейсы,
объявленные в своих `contract.go`. Хендлеры объявляют интерфейсы нужных им
юзкейсов; репозитории объявляют интерфейсы исполнителя SQL. Ограничения импортов
проверяет `depguard` в `make lint`.

Отдельного пакета `model` нет: между слоями передаётся доменная `Trip`,
а вход создания описан типом `create.Input`. Менеджер транзакций находится
непосредственно в `infra/postgres`, инициализация SDK — в
`infra/postgres/telemetry`, бизнес-метрики — в `infra/telemetry/tripmetrics`.
Отдельная модель для передачи данных сейчас не нужна: доменная `Trip` содержит
данные всех трёх сценариев. Пул и менеджер транзакций объединены работой с pgx.
При таком расположении инфраструктурных пакетов границы слоёв сохраняются:
пакеты создаются контейнером, домен и юзкейсы их не импортируют.
Код собирается вручную, без DI-фреймворка.

Основные решения:

- Изоляция — `Read Committed`: запрет двух активных поездок обеспечивает уникальный
  индекс, а завершение проверяет статус в самом `UPDATE`; более строгий уровень для этих операций не нужен.
- `TxManager.Do` открывает транзакцию и сохраняет её в контексте. Репозитории выбирают
  транзакцию из контекста или пул. Успех приводит к `COMMIT`, ошибка или паника — к `ROLLBACK`;
  паника пробрасывается наружу. Вложенный `Do` использует ту же транзакцию.
- Создание и завершение записывают поездку и историю статусов в одной транзакции.
  SQL строится `squirrel` с параметрами `$N`; работа с БД выполняется через `pgxpool`.
- Частичный уникальный индекс `trips_active_driver_idx` по `driver_id` для `status = 'active'`
  защищает от конкурентного создания. Его нарушение преобразуется в `409 driver_busy`.
- Юзкейс читает поездку, вызывает доменный `Finish`, затем в транзакции сохраняет
  поездку и историю. Завершение использует `UPDATE ... WHERE id = $1 AND status = 'active'`.
  Дополнительное чтение отличает отсутствующую поездку (`404`) от завершённой (`409`).

## Проверка наблюдаемости

Запустите сервис через `make run`. Адреса Jaeger, Grafana и Prometheus возьмите
из `tripgoctl connect`.

Создайте поездку, затем получите и завершите её:

```sh
curl -i -X POST http://localhost:8080/api/v1/trips \
  -H 'Content-Type: application/json' \
  -d '{"user_id":"11111111-1111-4111-8111-111111111111","driver_id":"22222222-2222-4222-8222-222222222222","start_point":{"latitude":55.75,"longitude":37.62},"end_point":{"latitude":55.8,"longitude":37.7},"price":500}'

trip_id='<id из ответа на создание>'
curl -i "http://localhost:8080/api/v1/trips/$trip_id"
curl -i -X POST "http://localhost:8080/api/v1/trips/$trip_id/finish"
```

HTTP-адрес в примере соответствует `HTTP_ADDR=:8080` из `.env.example`.
При повторном создании с тем же водителем завершите его предыдущую поездку,
иначе получите `409 driver_busy`.

1. В JSON-логе найдите запись `request handled` и скопируйте `trace_id`.
2. В Jaeger найдите этот трейс. Внутри HTTP-спана видны спан юзкейса и обращения к БД.
3. В Grafana откройте Explore и выберите источник Prometheus. Проверьте метрики
   `http_server_request_duration_seconds_count`, `db_client_operation_duration_seconds_count`,
   `tripgo_trips_created_total` и `tripgo_trips_completed_total`.
4. Проверьте, что `http_route` содержит шаблон `/api/v1/trips/{tripId}`, а не UUID поездки.
5. Для проверки недоступности коллектора остановите сервис и запустите его
   с `OTEL_EXPORTER_OTLP_ENDPOINT=http://127.0.0.1:1 make run`.
   Запросы должны продолжать выполняться. Ошибки экспорта записываются
   переданным логгером в stdout в JSON на уровне `Warn`.
   После проверки остановите сервис и верните обычный `make run`.

Middleware подключены в порядке `Recover → Tracing → Logging → Metrics → роутер`.
Логи пишутся в stdout в JSON. Записи внутри спанов содержат `trace_id` и `span_id`.
Трейсы и метрики уходят по OTLP в коллектор.
