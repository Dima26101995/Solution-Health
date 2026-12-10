# Целевая интеграционная архитектура «Здоровье+»

## 1. Что меняется

Мобильное приложение становится новым внешним каналом. Между ним и legacy-системами появляется слой интеграции:

- **API Gateway** — единая точка входа, OAuth2, rate limiting, WAF, маршрутизация.
- **Identity Provider** — OIDC/OAuth2, выдача токенов и JWKS.
- **Booking Orchestrator** — SAGA для записи, проверки полиса, оплаты и резерва лаборатории.
- **Policy Service** — ACL, кэш и асинхронная перепроверка полиса; внутренняя очередь и worker на диаграмме Level 1 не показаны.
- **LIS Integration Adapter** — ACL, приём результатов и команд резерва, outbox.
- **Event Bus (Kafka)** — события записи, оплаты и готовности анализов.
- **Notification Service** — существующий сервис, дорабатывается: единая отправка push/SMS/email через RabbitMQ, retry и DLQ.
- **Веб-портал** — существующий, переводится на OIDC/SSO; вызовы Расписания, CRM, 1С, платёжного шлюза и RabbitMQ сохраняются.
- **WAF** — внутренний защитный слой перед API Gateway и веб-порталом; на диаграмме Level 1 не показан.
- **Redis** — внутренний кэш полисов и слотов, счётчики rate limiting.
- **Observability** — внутренняя трассировка, correlation id и метрики.

Redis и Observability — внутренние инфраструктурные компоненты; на контекстной диаграмме C4 Level 1 они не показаны. Веб-портал переводится на OIDC/SSO; вызовы Расписания, CRM, 1С, платёжного шлюза и RabbitMQ сохраняются. На схеме отражены новые и изменённые потоки. Зелёным выделены новые системы и новый внешний канал, жёлтым — изменяемые, синим — существующие; внутренние контейнеры не раскрываются.

## 2. Новые и изменённые интеграции

| Интеграция | Стиль | Паттерн | Почему |
|---|---|---|---|
| Мобильное приложение → Identity Provider | Синхронный | OAuth2 Authorization Code + PKCE | Пользователь входит и получает access/refresh token; API Gateway токены не выдаёт |
| Веб-портал → Identity Provider | Синхронный | OIDC / SSO | Врачи и администраторы входят через Identity Provider; сессионная аутентификация заменяется, подмена сессии закрывается |
| Мобильное приложение → API Gateway | Синхронный | API Gateway, OAuth2 Bearer, rate limiting, WAF, Idempotency-Key | Клиент передаёт access token и Idempotency-Key; нужна единая точка аутентификации, ограничения нагрузки и маршрутизации |
| API Gateway → Identity Provider | Синхронный | OIDC / JWKS | Gateway получает ключи и проверяет подпись JWT локально, без вызова IDP на каждый запрос |
| API Gateway → Booking Orchestrator | Синхронный | REST/gRPC + timeout, circuit breaker | Клиент ждёт подтверждения записи; при сбое возвращается понятный статус |
| API Gateway → Расписание | Синхронный | REST + timeout, circuit breaker, кэш слотов, read-реплики | Мобильное приложение читает слоты и записи; кэш и read-реплики снижают нагрузку, Gateway не агрегирует |
| API Gateway → CRM | Синхронный | REST + timeout, circuit breaker | Мобильное приложение читает записи и результаты анализов; Gateway не агрегирует |
| API Gateway → Policy Service | Синхронный | REST + timeout, circuit breaker, кэш | Мобильное приложение читает статус полиса; проверка при записи идёт через Booking |
| Booking → Расписание | Синхронный | REST + Idempotency-Key, timeout, retry, circuit breaker | Нужно подтвердить слот до оплаты; повторный запрос не должен создать дубль |
| Booking → Policy Service | Синхронный | REST + кэш, timeout, circuit breaker, fallback `policy_pending` | Проверка полиса нужна для записи, но 1С медленная и нестабильная; кэш и fallback снимают блокировку |
| Policy Service → 1С | Синхронный | ACL, timeout, retry, circuit breaker | 1С — legacy со своим контрактом; ACL переводит формат и защищает от каскада |
| Booking → Платёжный шлюз | Синхронный | REST + Idempotency-Key, timeout, retry, circuit breaker, fallback `payment_pending` | Клиент ждёт оплату; повтор не должен списывать дважды; при тайм-ауте — статус «в обработке» |
| Платёжный шлюз → API Gateway → Booking Orchestrator | Асинхронный | Webhook, проверка подписи, идемпотентность | Шлюз не держит соединение; callback обновляет статус оплаты, повторная доставка не создаёт дубль |
| Booking → LIS Integration Adapter | Асинхронный | Команда в очередь, шаг SAGA | Резерв лаборатории не должен блокировать ответ пациенту; компенсация — отмена резерва |
| LIS → LIS Integration Adapter | Смешанный | ACL, адаптер FTP/SOAP/REST, outbox | LIS legacy; адаптер принимает разные форматы, результаты и команды резерва, фиксирует данные до публикации |
| LIS Integration Adapter → Event Bus | Асинхронный | Pub/Sub, at-least-once, DLQ | Событие `lab.result.ready` должно дойти до CRM и уведомлений даже при сбое потребителя |
| Booking → Event Bus | Асинхронный | Transactional Outbox, at-least-once | События `booking.created` и `payment.completed` публикуются без двойной записи; потребители получают их независимо |
| Event Bus → CRM | Асинхронный | Idempotent consumer, upsert по `resultId` | CRM обновляет анализы по `lab.result.ready`; повторная доставка не создаёт дубли |
| CRM → Event Bus | Асинхронный | Pub/Sub, `lab.result.available` | После обновления результата CRM публикует готовность; Notification Service отправляет push |
| Event Bus → Notification Service | Асинхронный | Pub/Sub: booking confirmed, lab.result.available | Уведомления по записи и готовности результата; не блокируют основной поток |
| Notification Service → RabbitMQ → провайдеры | Асинхронный | Очередь, лимиты, retry, DLQ | Push/SMS/email могут быть недоступны; очередь сглаживает пики, лимиты и DLQ не дают переполнить брокер |

Redis и Observability — внутренние компоненты; их взаимодействия не вынесены на C4 Level 1.

## 3. Комбинации стилей

- **Аутентификация** — мобильное приложение получает access/refresh token у Identity Provider по Authorization Code + PKCE, затем передаёт Bearer в API Gateway; Gateway проверяет JWT локально по JWKS. Веб-портал использует OIDC/SSO у того же Identity Provider.
- **Запись к врачу** — синхронный вход (пациент ждёт подтверждения) + асинхронные шаги (резерв лаборатории, события, уведомления) + SAGA-компенсации.
- **Результаты анализов** — асинхронная доставка: LIS → адаптер → Kafka → CRM → Event Bus → Notification Service; мобильное приложение читает результат синхронно через API Gateway → CRM.
- **Проверка полиса** — синхронный вызов с кэшем и fallback `policy_pending`; 1С не блокирует запись, перепроверка выполняется асинхронно.
- **Оплата** — синхронный вызов с Idempotency-Key; при тайм-ауте — статус `payment_pending`, подтверждение приходит через webhook.

## 4. Границы

- Внутри: API Gateway, Identity Provider, Booking Orchestrator, Policy Service, LIS Integration Adapter, Event Bus, Notification Service (изменяемый), Веб-портал (изменяемый), WAF, Redis, Observability; существующие Расписание, CRM, LIS, 1С, RabbitMQ.
- Снаружи: мобильное приложение как новый внешний канал, платёжный шлюз, провайдеры push/SMS/email.
- Вызовы Расписания, CRM, 1С, платёжного шлюза и RabbitMQ из веб-портала сохраняются; аутентификация переводится на OIDC.
