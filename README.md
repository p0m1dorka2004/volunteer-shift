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

## Структура репозитория

```text
.
├── .devcontainer/   # Dockerfile и настройки dev-контейнера
├── compose.yaml     # основной compose-файл
├── Makefile         # команды внутри контейнера
└── README.md
```

Сервисы, proto-контракты и инфраструктура будут добавляться в следующих этапах.
