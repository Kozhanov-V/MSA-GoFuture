# Мониторинг

Мониторинг делим на 4 слоя, чтобы ловить и технические проблемы (Kafka/Flink/коннекторы), и бизнес-деградацию (поездки/матчинг/платежи), и консистентность процессов (Saga).

1. Kafka Platform Health 
   - брокеры, партиции, ISR, диски, сетевые ошибки
   - производительность продьюсеров/консьюмеров
   - consumer lag по ключевым группам

2. Stream Processing Health (Flink/KStreams)
    - лаг по watermark / event-time
    - backpressure, checkpoint duration/failures
    - перерасход state/rocksdb, рестарты, падения операторов
3. Application/Domain Observability
    - RED метрики по сервисам + ошибки интеграций (Yandex Pay/Maps)
    - latency критических команд Saga (price/assign/auth)
    - “дубликаты/идемпотентность” как отдельный класс метрик
4. Saga / Process Monitoring
    - количество активных саг, “зависшие” по deadline
    - компенсации, таймауты, повторные попытки
    - распределение причин провалов (no driver, payment failed, fraud deny)

## Инструменты
- Prometheus: сбор метрик, плюс JMX exporters для Kafka/Flink.
- Grafana: единые дашборды: Kafka overview, Flink jobs, domain KPIs, SLO/error budget.
- Alertmanager: алерты по SLO, инфраструктуре Kafka/Flink, лагам, DLQ.
- Loki: логи сервисов/коннекторов/джобов, корреляция по traceId/eventId.
- OpenTelemetry traces: для сквозной трассировки Saga.

## Список метрик 

### Kafka (брокеры/топики)

- `kafka_server_brokertopicmetrics_messagesin_total (in rate)`
- `kafka_server_brokertopicmetrics_bytesin_total / bytesout_total`
- `kafka_server_replicamanager_underreplicatedpartitions`
- `kafka_controller_kafkacontroller_offlinepartitionscount`
- `kafka_network_requestmetrics_requestlatencyms{request=Produce|FetchConsumer}`
- `active_controller (1 ровно)`

### Consumer groups

- `consumer_lag{group,topic,partition} (через exporter/burrow)`
- `consumer_commit_rate`
- `rebalances_total и duration`

### Kafka Connect / Debezium

- `connector_status (RUNNING/FAILED)`
- `source_record_poll_rate, source_record_write_rate`
- `task_errors_total`
- `cdc_lag_seconds`

### Flink

- `job_uptime, job_restarts_total`
- `checkpoint_duration, checkpoint_failures_total`
- `backpressure_time_ms`
- `numRecordsIn/OutPerSecond`
- `watermark_lag_ms (event-time lag)`
- `state size / RocksDB compaction time`

### DLQ/Retry

- `dlq_messages_total{topic}`
- `retry_attempts_total`
- `dead_letter_ratio = dlq / (processed + dlq)`

### Business/Saga

- Booking:
   - bookings_created_total, bookings_cancelled_total
   - time_to_assign_driver_seconds (P50/P95/P99)
   - saga_inflight, saga_timeout_total, saga_compensation_total
- Pricing:
    - price_calc_latency_ms, surge_updates_total
- Payments:
    - payment_auth_success_ratio, payment_capture_success_ratio
  - psp_latency_ms, psp_error_rate
- Driver/Geo:
    - location_updates_ingested_total
    - geo_search_latency_ms, route_calc_latency_ms

### Алерты 

- Consumer lag по критическим группам > порога N минут.
- Under-replicated partitions > 0 устойчиво.
- Flink checkpoint failures > 0 устойчиво или watermark lag растёт.
- DLQ растёт (rate) или превышает абсолютный порог.
- Payment auth success ratio падает ниже SLO, либо PSP latency резко растёт.