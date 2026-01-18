# Доменные границы сервисов (карта сервисов под продуктовые команды)

## Context
В C3 монолита домены уже намечены (Booking, Driver, Pricing, Payments, Payouts, Notification, Geography, Analytics, Fraud), но связи “кошмарные” и через общую БД.

## Requirements

- Карта To-Be сервисов с границами, соответствующая 8 доменным командам.

- Минимизировать синхронные междоменные вызовы: перейти на события/саги там, где возможно.

## Карта сервисов 
Ниже — “целевое ядро” сервисов. Внутри домена допускается 1–2 сервиса на команду, но стартуем с одного (чтобы не раздробить раньше времени).

1. Booking Service (команда Booking)
   - Владение: жизненный цикл заказа/поездки (создание, назначение, состояния trip).
   - API: create booking, trip state, cancel, ETA.
   - События: BookingCreated/TripStarted/TripCompleted/BookingCancelled.
2. Driver Service (команда Driver)
    - Профиль водителя, статусы (online/offline), документы, рейтинг, доступность.
    - События: DriverOnline/DriverAssigned/DriverSuspended.
3. Geography Service (команда Geography)
    - Гео-поиск, зоны, маршруты, ETA; интеграции с Yandex Maps/альтернативами.
    - Хранилища: специализированный поиск (Elasticsearch/geo-index), кеш.
    - События: DriverLocationUpdated, ZoneUpdated, RouteCalculated (опционально).
4. Pricing Service (команда Pricing)
    - Тарифы, surge, промо, расчёт цены, правила.
    - События: PriceCalculated, SurgeUpdated.
5. Payments Service (команда Payments)
    - Платёжная авторизация/списание, статусы, интеграция с Yandex Pay и локальными PSP.
    - События: PaymentAuthorized, PaymentCaptured, PaymentFailed.
6. Payouts Service (часть Payments или отдельная подсистема; в исходной оргструктуре нет отдельной команды payouts — предположим ответственность Payments)
    - Выплаты водителям, балансы, расчёт комиссий, интеграция с bank API.
    - События: PayoutInitiated, PayoutCompleted, PayoutFailed.
7.  Service (команда Notification)
    - Устройства, шаблоны, отправка push/sms/email (push-интеграции: FCM/APNS/Huawei).
    - События: NotificationRequested, NotificationSent/Failed.
8. Fraud Service (команда Fraud)
    - Скоринг, правила/ML-фичи, блокировки операций.
   - События: FraudCheckRequested, FraudVerdictIssued.
9. Analytics Gateway / Events Collector (команда Analytics)
    - Сбор доменных событий в DWH/ClickHouse, потоковая обработка (подробно Task4).
   - События: доменные + технические.
