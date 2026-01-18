
## План миграции

| Домен/сервис | Источники данных в монолите (типовые сущности) | Целевая модель хранения                  | Стратегия миграции                                                                       | Критические риски и митигации                                                        |
| ------------ | ---------------------------------------------- | ---------------------------------------- | ---------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------ |
| Notification | devices, templates, notification_logs          | Notification DB (Postgres) + Redis cache | 1) backfill устройств/шаблонов 2) CDC по изменениям устройств 3) cutover отправки        | Дублирование отправок → idempotency key на NotificationRequested                     |
| Fraud        | rules, scores, blocked_entities                | Fraud DB                                 | 1) backfill правил 2) сначала advisory (не блокирует), затем enforcement                 | Ложные блокировки → staged rollout, мониторинг precision/recall                      |
| Geography    | driver_locations, zones, routes_cache          | Geo index (ES) + Redis                   | 1) backfill зон/водителей 2) поток обновлений локации (event) 3) cutover поиска          | Высокая нагрузка → партиционирование по гео/региону, агрегация обновлений            |
| Pricing      | pricing_rules, promos, surge_state             | Pricing DB + Redis                       | 1) backfill правил 2) CDC для правил 3) cutover расчёта цены                             | Несогласованность кеша → versioned rules + cache busting                             |
| Driver       | drivers, docs, ratings, statuses               | Driver DB                                | 1) backfill профилей 2) CDC изменений 3) cutover API профиля/статусов                    | Конфликт источника истины → в момент cutover монолит перестаёт писать в эти сущности |
| Payments     | payments, transactions, invoices               | Payments DB                              | 1) backfill исторических платежей (батч) 2) CDC по новым 3) cutover авторизации/списания | Финансовые расхождения → двойная сверка, reconciliation job, аудит                   |
| Payouts      | balances, payouts, ledger                      | Payouts DB (желательно ledger-подход)    | 1) backfill ledger 2) CDC 3) cutover выплат                                              | Идемпотентность выплат → idempotency key + состояние payout                          |
| Booking      | bookings, trips, assignments, trip_events      | Booking DB                               | 1) начать с read-side (история/статусы) 2) CDC 3) затем write-side и Saga                | Самый сложный домен → shadow reads, контрактное тестирование, feature flags          |

## Практические приёмы миграции больших объёмов (общие)

- Backfill делать батчами по диапазонам ключей/датам (например, по месяцам поездок), с контролем прогресса и повторяемостью.

- CDC контролировать по lag-метрикам и алертам.

- Cutover проводить canary-переключением через gateway: 1–5% трафика → 25% → 100%.

- На весь период миграции: жёсткая идемпотентность (request id, event id), DLQ/retry на асинхронных каналах.