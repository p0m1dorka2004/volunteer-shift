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

### Инфраструктура

В `compose.yaml` также поднимаются Kafka в KRaft-режиме, Kafka UI (`http://localhost:8085`), Redis и PostgreSQL-шарды. Kafka пока не используется сервисами и подготовлена для следующего этапа.

## Генерация proto-кода

```powershell
docker compose exec dev make proto
```

Команда проверяет контракты через `buf lint` и генерирует Go-, gRPC-, gateway- и OpenAPI-код в каталог `gen/`.

## Тесты

```powershell
docker compose exec dev make test
docker compose exec dev make test-integration
```

`make test-integration` использует запущенные контейнеры PostgreSQL-шардов и Redis.

## Структура репозитория

```text
.
├── .devcontainer/          # Dockerfile и настройки dev-контейнера
├── gen/                    # сгенерированный Go/gRPC/OpenAPI код
├── proto/                  # proto-контракты сервисов
├── services/
│   └── volunteer-service/  # профили волонтёров, допуск, рейтинг
├── buf.yaml                # конфигурация Buf
├── buf.gen.yaml            # шаблон генерации
├── compose.yaml            # сервисы и инфраструктура
├── go.mod                  # Go-модуль
├── Makefile                # команды внутри контейнера
└── README.md
```

Следующие этапы — `event-service`, `notification-service`, API Gateway и Kafka-события.
