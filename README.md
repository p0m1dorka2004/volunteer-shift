# VolunteerShift

Микросервисная платформа организации волонтёрских смен на городских мероприятиях.

Проект разрабатывается на Go. Вся среда разработки и инфраструктура запускаются в Docker, поэтому на хосте не требуется устанавливать Go, PostgreSQL, Redis, Kafka и protobuf-инструменты.

## Среда разработки

Основной рабочий контейнер `dev` содержит:

- Go 1.27.5;
- Buf и плагины `protoc-gen-go`, `protoc-gen-go-grpc`, `grpc-gateway`, `openapiv2`;
- `gopls`, `dlv`, `goimports`, `golangci-lint`;
- `grpcurl`;
- клиенты `psql` и `redis-cli`;
- Git, Make, jq, curl.

## Быстрый старт

```powershell
docker compose up -d --build
docker compose exec dev bash
```

Проверка инструментов без входа в контейнер:

```powershell
docker compose run --rm dev go version
docker compose run --rm dev buf --version
docker compose run --rm dev golangci-lint --version
```

Остановка:

```powershell
docker compose down
```

## VS Code

Откройте папку проекта и выполните команду **Dev Containers: Reopen in Container**. Конфигурация находится в `.devcontainer/devcontainer.json`.

## Сервисы

### volunteer-service

Первый доменный сервис. Отвечает за профили волонтёров, проверку допуска к смене, рейтинг и кэширование.

- gRPC: `localhost:50051`
- REST: `localhost:8081`
- healthcheck: `http://localhost:8081/healthz`
- PostgreSQL-шарды: `volunteer-db-0`, `volunteer-db-1`
- Redis: кэш профилей и рейтинг по городам

Запуск и проверка:

```powershell
docker compose up -d --build volunteer-service
Invoke-RestMethod http://localhost:8081/healthz
docker compose exec dev grpcurl -plaintext volunteer-service:50051 list
```

Пример REST-запроса:

```powershell
Invoke-RestMethod -Uri http://localhost:8081/v1/volunteers -Method Post -ContentType "application/json" -Body '{"fullName":"Ivan Petrov","email":"ivan@example.com","cityId":"moscow","skills":["lifting"]}'
```

### event-service

Отвечает за мероприятия, смены, заявки и подтверждение явки. При записи на смену синхронно проверяет волонтёра через gRPC `volunteer-service`.

- gRPC: `localhost:50052`
- REST: `localhost:8082`
- healthcheck: `http://localhost:8082/healthz`
- PostgreSQL: `event-db`
- Redis: кэш карточек мероприятий
- Kafka: публикует события в `volunteer.application.events` и `volunteer.attendance.events`

### Инфраструктура

В `compose.yaml` поднимаются Kafka в KRaft-режиме, Kafka UI (`http://localhost:8085`), Redis, PostgreSQL-шарды волонтёров и база мероприятий. `kafka-init` создаёт топики `volunteer.application.events`, `volunteer.attendance.events` и `volunteer.hours.events`.

## Генерация proto-кода

```powershell
docker compose exec dev make proto
```

Команда проверяет контракты через `buf lint` и генерирует Go-, gRPC-, gateway- и OpenAPI-код в каталог `gen/`.

## Тесты

```powershell
docker compose exec dev make test
```

Тесты используют запущенные контейнеры PostgreSQL-шардов и Redis.

## Структура репозитория

```text
.
├── .devcontainer/          # Dockerfile и настройки dev-контейнера
├── gen/                    # сгенерированный Go/gRPC/OpenAPI код
├── proto/                  # proto-контракты сервисов
├── services/
│   ├── event-service/      # мероприятия, смены, заявки
│   └── volunteer-service/  # профили волонтёров, допуск, рейтинг
├── buf.yaml                # конфигурация Buf
├── buf.gen.yaml            # шаблон генерации
├── compose.yaml            # сервисы и инфраструктура
├── go.mod                  # Go-модуль
├── Makefile                # команды внутри контейнера
└── README.md
```

Следующие этапы — чтение Kafka-событий в `volunteer-service`, `notification-service` и API Gateway.
