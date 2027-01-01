<div align="center">

# 🔁 Saga Orchestrator

**Координация распределённых бизнес-процессов FitFlow через Kafka.**

[FitFlow overview](https://github.com/Maru3022/project-hub) · [GitHub Actions](https://github.com/Maru3022/Saga-Orchestrator/actions)

![Java 17](https://img.shields.io/badge/Java-17-orange?logo=openjdk)
![Spring Boot](https://img.shields.io/badge/Spring%20Boot-4.1.4-6DB33F?logo=springboot)
![Kafka](https://img.shields.io/badge/Kafka-event%20driven-231F20?logo=apachekafka)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-persisted%20state-4169E1?logo=postgresql)
![Redis](https://img.shields.io/badge/Redis-runtime%20state-DC382D?logo=redis)
![Eureka](https://img.shields.io/badge/Discovery-Eureka-blue)

</div>

---

## 🎯 Назначение

Saga Orchestrator управляет многошаговыми распределёнными процессами, в которых нельзя использовать одну общую ACID-транзакцию для нескольких микросервисов.

Основной сценарий — **CREATE_PROGRAM**: после регистрации пользователя оркестратор запускает шаги уведомления, создания кабинета и расчёта питания. Если один из шагов окончательно завершается ошибкой, запускаются компенсирующие действия в обратном порядке.

## 🧭 Навигация

- [Сценарий Saga](#-сценарий-create_program)
- [Архитектурные механизмы](#-архитектурные-механизмы)
- [HTTP API](#-http-api)
- [Kafka topics](#-kafka-topics)
- [Запуск](#-локальный-запуск)
- [Экосистема](#-экосистема-fitflow)

## 🔄 Сценарий CREATE_PROGRAM

```mermaid
sequenceDiagram
    participant User as User Service
    participant Kafka
    participant Saga as Saga Orchestrator
    participant Notify as Notification
    participant Trains as Trains / Cabinet
    participant Nutrition as Nutrition

    User->>Kafka: user.created
    Kafka->>Saga: start event
    Saga->>Notify: send notification
    Notify-->>Saga: success
    Saga->>Trains: create cabinet
    Trains-->>Saga: success
    Saga->>Nutrition: calculate nutrition
    Nutrition-->>Saga: failure
    Saga->>Trains: compensate cabinet
    Saga->>Notify: compensate notification
    Saga->>Kafka: COMPENSATED
```

Схема показывает последовательность и идею компенсации. Реальный набор шагов и доступность отдельных обработчиков определяются текущей конфигурацией и кодом соответствующего flow.

## 🧩 Архитектурные механизмы

В репозитории есть два способа исполнения Saga:

### 1. Event-driven flow

- Стартует от события user.created.
- Состояние экземпляра Saga хранится в PostgreSQL и управляется Flyway-схемой.
- Шаги координируются через Kafka commands/responses.
- Команды и ответы обрабатываются с учётом повторной доставки.
- Таймауты позволяют обнаруживать зависшие процессы.

### 2. Generic StepHandler flow

- Запускается через REST endpoint.
- Цепочка шагов собрана из StepHandler-компонентов.
- Состояние этого flow хранится в Redis с TTL.
- При ошибке выполняется retry, после исчерпания попыток — компенсация в обратном порядке.

<details>
<summary><strong>Идемпотентность, retry и компенсации</strong></summary>

- Запуск саги защищён проверкой correlationId.
- Для повторов применяется ограниченное число попыток; значение по умолчанию в текущем README — 3.
- Компенсирующие шаги выполняются в обратном порядке относительно уже завершённых шагов.
- SagaTimeoutMonitor периодически ищет процессы, которые не обновлялись дольше заданного timeout.

</details>

## 🔌 HTTP API

| Метод | Endpoint | Назначение / доступ |
|---|---|---|
| POST | `/api/v1/sagas/create-program` | Запустить generic CREATE_PROGRAM flow; возвращает 202 Accepted |
| GET | `/api/v1/sagas/{sagaId}` | Получить состояние Saga; требуется `X-User-Id` владельца |

Оба маршрута объявлены под префиксом `/api/v1/sagas`. Запросы должны проходить через доверенный API Gateway; контроллер сверяет `X-User-Id` с владельцем процесса.

## 📨 Kafka topics

| Topic | Направление | Назначение |
|---|---|---|
| user.created / saga.user.created | Consume | Событие для старта Saga |
| saga.notification.send | Produce | Команда Notification |
| saga.cabinet.create | Produce | Команда создания кабинета |
| saga.nutrition.calculate | Produce | Команда Nutrition |
| saga.notification.response | Consume | Ответ Notification |
| saga.cabinet.response | Consume | Ответ шага кабинета |
| saga.nutrition.response | Consume | Ответ Nutrition |
| saga-notification-command | Produce | Generic Saga command |
| saga-notification-response | Consume | Generic Saga response |
| saga-trains-command / saga-trains-response | Produce / Consume | Generic Trains step |
| *.DLT | Consume/diagnostics | Dead Letter Topics для необработанных сообщений |

## 🧰 Технологический стек

Java 17 · Spring Boot 4.1.4 · Spring Cloud 2025.1.6 · Spring Kafka · PostgreSQL · Flyway · Redis · Netflix Eureka Client · Spring Boot Actuator · JUnit 5 · Docker · Kubernetes · GitHub Actions.

## ⚡ Локальный запуск

### Требования

JDK 17+, Maven, PostgreSQL, Redis и Kafka. Eureka Server нужен, если приложение запускается как зарегистрированный сервис платформы.

### Настройка окружения

```dotenv
POSTGRES_URL=jdbc:postgresql://localhost:5432/saga_orchestrator
POSTGRES_USER=postgres
POSTGRES_PASSWORD=
SPRING_KAFKA_BOOTSTRAP_SERVERS=localhost:9092
REDIS_HOST=localhost
REDIS_PORT=6379
EUREKA_URI=http://localhost:8761/eureka
```

Перед запуском проверьте названия переменных в application configuration вашего checkout.

### Сборка и тесты

```bash
mvn -B verify
```

### Запуск

```bash
mvn spring-boot:run
```

Ожидаемый локальный порт — **8090**. Health и метрики доступны через Actuator:

- /actuator/health
- /actuator/prometheus

## 🔗 Экосистема FitFlow

| Репозиторий | Роль |
|---|---|
| [project-hub](https://github.com/Maru3022/project-hub) | Общая архитектура |
| [API_Gateway](https://github.com/Maru3022/API_Gateway) | Входной шлюз |
| [Eureka-server](https://github.com/Maru3022/Eureka-server) | Service discovery |
| [Training_Notification](https://github.com/Maru3022/Training_Notification) | Saga step: уведомления |
| [Training-Servive](https://github.com/Maru3022/Training-Servive) | Создание тренировочного кабинета |
| [Trains-Service](https://github.com/Maru3022/Trains-Service) | Generic Saga step для тренировочного кабинета |
| [Training-Nutrition](https://github.com/Maru3022/Training-Nutrition) | Saga step: расчёт питания |
| [fitflow-local](https://github.com/Maru3022/fitflow-local) | Полная локальная интеграционная среда |

---

<p align="center"><sub>Saga Orchestrator · command → execute → respond → compensate</sub></p>


## Текущая конфигурация сборки

| Параметр | Версия в текущем `main` |
|---|---|
| Java | 17 |
| Spring Boot | 4.1.4 |
| Spring Cloud | 2025.1.6 |

Источник истины для этих значений — `pom.xml` текущей ветки. Интеграционный runtime FitFlow может закреплять отдельный проверенный commit сервиса в `fitflow-local/runtime-manifest.json`; такой pin не меняет версию default branch этого репозитория.
