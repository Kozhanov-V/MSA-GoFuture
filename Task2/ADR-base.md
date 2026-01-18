## 1) Task2 — Событийная платформа (Event-Driven) для GoFuture

### Модель доменных событий и единый event envelope
* Цель: спроектировать событийную платформу, которая выдержит 500k конкурентных поездок, обеспечит реал-тайм обработку (ценообразование, хот-зоны, гео-события), и позволит командам развивать домены независимо.
* Сделаем: модель доменных событий, схему Kafka-топиков с партиционированием по регионам, потоковую обработку (Kafka Streams/Flink), Saga (вид + события/компенсации), надёжную доставку (outbox/inbox, DLQ/retry, schema registry), мониторинг и метрики, и отразим это на C2 To-Be.

### Требования

* Доменные события (BookingCreated, DriverLocationUpdated, PriceCalculated, PaymentAuthorized, TripStarted/Completed, etc.).
* Kafka топики + партиционирование по **region.
* Реал-тайм обработка: consumers (KStreams/Flink).
* Выбран вид Saga + проработаны события/компенсации.
* Надёжная доставка (at-least-once + идемпотентность, DLQ, retries, schema registry, outbox/inbox).
* Мониторинг: подход + метрики, инструменты (Prometheus/Grafana/Loki/Alertmanager) отражены в C2.

### Предположения

* Kafka — целевая шина событий (RabbitMQ остаётся временно для legacy Celery, но новый функционал уходит в Kafka).
* Для multi-region (полноценно в Task3) закладываем region-aware модель: ключи/топики учитывают регион, чтобы потом можно было разнести по кластерам.
* В платформе данных уже есть Spark/Flink — используем Flink для тяжёлых real-time вычислений, а **Kafka Streams** для “лёгкой” трансформации в сервисах.

---

## 3) Решение 


**Context**
Нужно гарантировать совместимость между командами, эволюцию схем и наблюдаемость сквозных бизнес-процессов.

**Requirements**

* События должны быть типизированы, версионированы, переносимы между регионами.
* Нужна корреляция (traceId / bookingId), идемпотентность.

**Decision**

* Вводим единый event envelope (метаданные + payload), формат сериализации: Avro или Protobuf + Schema Registry.
* Минимальный envelope:

```
eventId (uuid)              // для идемпотентности
eventType (string)          // BookingCreated v1
schemaVersion (int)         // версия payload
occurredAt (ts)             // время факта в домене
producedAt (ts)             // время публикации
regionId (string)           // EU-FI, SA-BR, SEA-SG ...
producer (service name)
partitionKey (string)       // вычисляемое значение для Kafka key
correlationId/traceId (string)
subjectId (string)          // bookingId / driverId / paymentId
headers: tenantId(optional), userId(optional), etc.
payload: {...}              // доменная часть
```

**Альтернативы**

* JSON без схем - быстрее старт, но ломает эволюцию и контроль контрактов.
* Тянуть события напрямую из БД без доменного слоя - ухудшает качество доменной модели.

**Риски**

* Schema Registry требует дисциплины: совместимость схем (backward/forward), код-ген.

---

### Список доменных событий (ядро)

**Context**
Нужны события, покрывающие поездку end-to-end и real-time задачи.

**Decision — базовый каталог событий (минимально достаточный)**
**Booking / Trip**

* `BookingCreated`
* `BookingCancelled`
* `TripDriverAssignmentRequested`
* `TripDriverAssigned`
* `TripStarted`
* `TripCompleted`
* `TripFailed`

**Driver**

* `DriverOnlined`, `DriverOfflined`
* `DriverLocationUpdated` 
* `DriverAvailabilityChanged`
* `DriverSuspended`

**Geography**

* `RouteCalculated`
* `ETAUpdated`
* `ZoneUpdated` 

**Pricing**

* `PriceQuoteRequested`
* `PriceCalculated`
* `SurgeStateUpdated` 

**Payments / Payouts**

* `PaymentAuthorizationRequested`
* `PaymentAuthorized`
* `PaymentCaptured`
* `PaymentFailed`
* `PayoutInitiated`
* `PayoutCompleted`
* `PayoutFailed`

**Fraud**

* `FraudCheckRequested`
* `FraudVerdictIssued`

**Notification**

* `NotificationRequested`
* `NotificationSent`
* `NotificationFailed`

**Analytics (технические)**

* `DomainEventRecorded` 

---

### Kafka: топики и партиционирование по регионам

**Context**
Нужно масштабировать обработку и изоляцию по регионам, сохраняя порядок событий по ключевым сущностям.

**Requirements**

* Порядок событий по bookingId/driverId внутри региона.
* Возможность шардирования/масштабирования потребителей.
* Готовность к multi-region.

**Decision**

1. **Нейминг топиков**:
   `gofuture.<region>.<domain>.<event>` для “фактов” и `gofuture.<region>.<domain>.<stream>` для агрегатов/потоков.
   Примеры:

* `gofuture.eu-fi.booking.events`
* `gofuture.eu-fi.driver.location`
* `gofuture.sea-sg.pricing.events`
* `gofuture.sa-br.payments.events`

2. **Partition key** (Kafka message key) — всегда включает регион:

* Для booking-событий: `key = regionId + ":" + bookingId`
* Для driver-локации: `key = regionId + ":" + driverId`
* Для платежей: `key = regionId + ":" + paymentId`

3. **Типы топиков по ретеншну/политике**

* Высокочастотные (локации): `driver.location` — compacted + короткая ретеншн (например 1–6 часов), чтобы хранить актуальное состояние и немного истории.
* Бизнес-факты (booking/payments): `*.events` — retention 7–30 дней (зависит от требований расследований/аналитики), без compaction.
* Команды/оркестрационные сообщения Saga: `*.commands` — retention короче (1–7 дней) + DLQ.
* DLQ: `gofuture.<region>.dlq.<domain>` — retention 14–30 дней.

4. **Replication factor / HA** (внутри региона): минимум RF=3, min.insync.replicas=2 для критичных топиков.

**Alternatives**

* Один топик на домен без региона - проще, но усложняет будущий multi-region и управление потоками.
* Отдельный Kafka-кластер на каждый регион уже сейчас - хорошо, но может быть тяжело операционно на раннем этапе.

**Risks**

* Рост числа топиков (region × domain) - нужен контроль (каталог топиков, IaC).
* Для DriverLocationUpdated очень высокий TPS - нужна агрегация/дедуп на продьюсере и ограничения частоты.

**Consequences**

* Упорядочивание и масштабирование “естественным образом” по региону и сущности.


### Stream processing: Kafka Streams vs Flink

**Context**
Часть задач — лёгкие преобразования/обогащения, часть — тяжёлые real-time вычисления (surge/hot zones).

**Decision**

* **Kafka Streams** используем *внутри доменных сервисов* для:

    * обогащения/джойнов небольших state stores;
    * фильтрации/нормализации событий;
    * простых агрегатов “в пределах сервиса”.
  
* **Flink** используем как централизованный real-time processing layer для:

    * детектора hot-zones и дисбаланса спрос/предложение;
    * расчёта агрегатов для surge;
    * near-real-time витрин для аналитики/операционных дашбордов;
    * сложных джойнов между потоками.

**Risks**

* Flink потребует эксплуатации. Зато лучше подходит под heavy streaming.

**Consequences**

* Реал-тайм функции становятся масштабируемыми независимо от транзакционных сервисов.

---

### ADR-02.5 — Saga: выбор вида и проработка событий/компенсаций

**Context**
Критические процессы (создание поездки, назначение водителя, платежи) распределены по доменам, поэтому нужна управляемая консистентность.

**Требования**

* Контроль таймаутов/дедлайнов.
* Явные компенсации.
* Наблюдаемость и дебаг.

**Decision — Saga Orchestration (оркестрация)**

* Оркестратор: **Booking Service**.
* Коммуникация: команды/события через Kafka.

**Пример Saga: “Создание поездки + оплата”**

1. `BookingCreated`
2. Оркестратор публикует `PriceQuoteRequested`
3. Pricing отвечает `PriceCalculated` (или `PriceCalculationFailed`)
4. Оркестратор публикует `TripDriverAssignmentRequested`
5. Driver/Geography публикуют `TripDriverAssigned` (или `TripNoDriverFound`)
6. Оркестратор публикует `PaymentAuthorizationRequested`
7. Payments публикует `PaymentAuthorized` или `PaymentFailed`
8. При успехе — продолжение до `TripStarted` / `TripCompleted` и затем `PaymentCaptured`
9. Компенсации:

    * если `PaymentFailed` → `BookingCancelled` + уведомление
    * если `TripNoDriverFound` → `BookingCancelled` (или “retry поиск” до deadline)
    * если отмена пользователем → `BookingCancelled` + “release driver” (если уже назначен)

**Alternatives**

* Choreography (хореография) для всего - проще старт, но сложно контролировать таймауты/инциденты.
* Оркестратор отдельным сервисом платформы - возможно, но усложняет владение процессом.

**Trade-offs / Risks**

* Оркестратор может стать “толстым” - ограничиваемся orchestration только для критических саг, остальное — события.

**Consequences**

* Появляется единый контроль жизненного цикла поездки и прозрачная диагностика “где зависло”.

---

### Надёжная доставка: outbox/inbox, идемпотентность, retry/DLQ

**Context**
Kafka даёт at-least-once, значит нужны гарантии на уровне приложения: “не потерять” и “не задвоить”.

**Decision**
**Производители (producers)**

* Для транзакционных сервисов (Booking/Payments/Payouts) используем **Transactional Outbox**:

    * Сервис пишет бизнес-данные + запись outbox в одной транзакции БД.
    * Kafka Connect (Debezium/outbox connector) публикует в Kafka.
* Где возможно, допускаем прямую публикацию с идемпотентным продьюсером, но outbox — стандарт для критичного.

**Потребители (consumers)**

* **Inbox / idempotency store**: таблица обработанных `eventId` (с TTL), чтобы безопасно переживать повторы.
* Обработка “прочитал → обработал → зафиксировал offset” (commit после успешной бизнес-операции).

**Retries и DLQ**

* Retry-топики по задержкам:
  `...retry.10s`, `...retry.1m`, `...retry.5m`, затем `...dlq`
* В DLQ кладём: исходное событие + причина + stacktrace hash + consumer group.

**Schema compatibility**

* Schema Registry режим: **BACKWARD** для продюсеров, чтобы старые потребители не ломались.
* Запрет breaking changes без версии события (например, `BookingCreated.v2`).

**Consequences**

* Минимизация потерь/дубликатов и управляемая обработка ошибок без ручного “перезапуска”.

---
