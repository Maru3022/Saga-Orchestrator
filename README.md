<div align="center">

# 🔁 Saga Orchestrator

**Координация распределённых бизнес-процессов FitFlow**

[![Java](https://img.shields.io/badge/Java-17-orange?logo=openjdk)](https://openjdk.org/)
[![Spring Boot](https://img.shields.io/badge/Spring%20Boot-4.0.10-brightgreen?logo=springboot)](https://spring.io/projects/spring-boot)
[![Spring Cloud](https://img.shields.io/badge/Spring%20Cloud-2025.1.5-6DB33F?logo=spring)](https://spring.io/projects/spring-cloud)
[![Kafka](https://img.shields.io/badge/Kafka-event%20orchestration-231F20?logo=apachekafka)](https://kafka.apache.org/)
[![PostgreSQL](https://img.shields.io/badge/PostgreSQL-state-4169E1?logo=postgresql)](https://www.postgresql.org/)
[![Redis](https://img.shields.io/badge/Redis-state%20cache-DC382D?logo=redis)](https://redis.io/)
[![CI](https://github.com/Maru3022/Saga-Orchestrator/actions/workflows/ci.yml/badge.svg?branch=security%2Ffitflow-runtime-cve-patch-20261222)](https://github.com/Maru3022/Saga-Orchestrator/actions/workflows/ci.yml)
[![Security](https://github.com/Maru3022/Saga-Orchestrator/actions/workflows/security.yml/badge.svg?branch=security%2Ffitflow-runtime-cve-patch-20261222)](https://github.com/Maru3022/Saga-Orchestrator/actions/workflows/security.yml)

[FitFlow overview](https://github.com/Maru3022/project-hub) · [Actions](https://github.com/Maru3022/Saga-Orchestrator/actions) · [Открытый PR](https://github.com/Maru3022/Saga-Orchestrator/pull/15)

</div>

---

## Навигация

- [Роль оркестратора](#-роль-оркестратора)
- [Бизнес-процесс](#-бизнес-процесс)
- [Обработка сбоев](#-обработка-сбоев)
- [Kafka-контракты](#-kafka-контракты)
- [HTTP API](#-http-api)
- [Локальная разработка](#-локальная-разработка)

## 🎯 Роль оркестратора

Saga Orchestrator управляет многошаговыми операциями, затрагивающими несколько независимых сервисов. Вместо распределённой ACID-транзакции он хранит состояние процесса, отправляет команды участникам и координирует дальнейшие шаги по результатам их выполнения.

Основной сценарий платформы — создание пользовательского набора связанных ресурсов: уведомление, тренировочный кабинет и данные питания.

## 🗺️ Бизнес-процесс

~~~mermaid
flowchart TD
    Start[User created event] --> Init[Create Saga state]
    Init --> Notify[Notification step]
    Notify -->|success| Cabinet[Training cabinet step]
    Notify -->|failure| RollbackUser[Compensate user step]
    Cabinet -->|success| Nutrition[Nutrition step]
    Cabinet -->|failure| RollbackNotify[Compensate notification]
    Nutrition -->|success| Done[COMPLETED]
    Nutrition -->|failure| RollbackCabinet[Compensate cabinet]
    RollbackCabinet --> RollbackNotify
    RollbackNotify --> RollbackUser
    RollbackUser --> Failed[COMPENSATED / FAILED]
~~~

Конкретный порядок шагов и список компенсирующих операций определяются обработчиками и конфигурацией активной ветки.

## 🛡️ Обработка сбоев

| Механизм | Назначение |
|---|---|
| Persisted state | Хранение статуса и прогресса Saga |
| Idempotency | Защита от повторного старта для одного correlation ID |
| Retry | Повтор временно неуспешного шага в заданных пределах |
| Compensation | Компенсирующие команды для ранее завершённых шагов |
| Timeout monitor | Обнаружение зависших процессов |
| Dead Letter Topics | Изоляция сообщений, которые не удалось обработать |
| Kafka | Асинхронная связь между оркестратором и участниками |

В текущем коде есть event-driven orchestration и отдельный generic StepHandler flow. Это разные входные сценарии; не смешивайте их payloads и топики.

## 📨 Kafka-контракты

| Топики | Направление | Назначение |
|---|---|---|
| **user.created**, **saga.user.created** | Consume | Событие для запуска процесса |
| **saga.notification.send**, **saga.cabinet.create**, **saga.nutrition.calculate** | Produce | Команды сервисам-участникам |
| **saga.notification.response**, **saga.cabinet.response**, **saga.nutrition.response** | Consume | Ответы шагов |
| **saga-notification-command**, **saga-trains-command**, **saga-nutrition-command** | Produce | Команды generic flow |
| ***.compensate** | Produce | Компенсационные операции |

Точные схемы payload, retry policy и DLT-настройки проверяйте в listeners/configuration и integration tests.

## 🌐 HTTP API

| Метод | Endpoint | Назначение |
|---|---|---|
| POST | **/saga/create-program** | Запуск generic Saga flow |
| GET | **/saga/{sagaId}** | Получение состояния операции |

API может возвращать асинхронное принятие операции; для отслеживания результата используйте сохранённый идентификатор Saga.

## 🚀 Локальная разработка

**Требования:** JDK 17, Maven Wrapper, PostgreSQL, Redis и Kafka для интеграционных сценариев. Eureka требуется при запуске в общей платформенной конфигурации.

~~~bash
git clone https://github.com/Maru3022/Saga-Orchestrator.git
cd Saga-Orchestrator

# Сборка и все Maven-проверки
./mvnw clean verify

# Локальный запуск
./mvnw spring-boot:run
~~~

## 🔍 Отладка

При разборе зависшей Saga последовательно проверьте:

1. Сохранённое состояние и последний успешно обработанный шаг.
2. Наличие команды в Kafka и факт её обработки сервисом-участником.
3. Ответный topic, retry/DLT и correlation ID.
4. Логи оркестратора и участника с одинаковым идентификатором операции.
5. Состояние компенсации и её результат.

## 🔗 Участники Saga

- [Training Notification](https://github.com/Maru3022/Training_Notification)
- [Trains Service](https://github.com/Maru3022/Trains-Service)
- [Training Nutrition](https://github.com/Maru3022/Training-Nutrition)
- [Training Service](https://github.com/Maru3022/Training-Servive)
- [Eureka Server](https://github.com/Maru3022/Eureka-server)

---

<sub>FitFlow Saga Orchestrator · Kafka · Retry · Idempotency · Compensation</sub>
