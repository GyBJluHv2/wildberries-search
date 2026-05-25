# Сейчас ищут: Top-N поисковых запросов за 5 минут

Решение тестового задания для команды Поиска Wildberries (Backend Go). 

Основной фокус в архитектуре сделан на алгоритмическую эффективность, правильную работу с памятью под highload и прагматизм. В проекте намеренно нет оверинжиниринга, десятка слоев абстракций и лишних интерфейсов — только конкретные структуры данных, заточенные под быстрые чтение и запись.

## Что реализовано

- Kafka consumer принимает события поиска.
- In-memory хранилище: 256 шардов, в каждом кольцо из 300 секундных бакетов.
- Фоновый агрегатор раз в секунду считает Top-N за последние 5 минут.
- Top-N строится через `container/heap` как min-heap размера `K`.
- HTTP API отдает готовый срез через RCU (`atomic.Value.Load()`), чтение происходит за O(1) без мьютексов.
- Динамический stop-list работает через Copy-on-Write и `atomic.Pointer`.
- In-memory rate limiter дропает дубли одних и тех же запросов от одного юзера/IP в коротком окне.
- Написаны unit-тесты и benchmarks для горячих путей.

## Быстрый запуск

```bash
docker compose up --build
```

Проверить сервис:

```bash
curl http://localhost:8080/healthz -i
curl http://localhost:8080/top
```

Если порт `8080` уже занят, можно выбрать другой внешний порт:

```powershell
$env:HTTP_PORT = "18080"
docker compose up --build
curl.exe http://localhost:18080/top
```

Отправить тестовые события в Kafka:

```bash
docker compose exec kafka kafka-console-producer.sh \
  --bootstrap-server kafka:9092 \
  --topic search-events
```

Если используется официальный образ `apache/kafka`, утилиты Kafka лежат в `/opt/kafka/bin`:

```bash
docker compose exec kafka /opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server kafka:9092 \
  --topic search-events
```

Пример payload для producer:

```json
{"query":"iphone 17","user_id":"u-1","ip_address":"10.0.0.1","event_ts":"2026-05-25T12:00:00Z"}
{"query":"iphone 17","user_id":"u-2","ip_address":"10.0.0.2","event_ts":"2026-05-25T12:00:01Z"}
{"query":"airpods pro 3","user_id":"u-3","ip_address":"10.0.0.3","event_ts":"2026-05-25T12:00:02Z"}
```

Важно: в реальном запуске `event_ts` должен попадать в последние 5 минут относительно времени сервиса. Если поле не передано, используется текущее время обработки.

## HTTP API

Получить текущий топ:

```bash
curl 'http://localhost:8080/top?n=10'
```

Ответ:

```json
[
  {"query":"iphone 17","count":42},
  {"query":"airpods pro 3","count":17}
]
```

Добавить слово в stop-list без перезапуска:

```bash
curl -X POST http://localhost:8080/stop-list \
  -H 'Content-Type: application/json' \
  -d '{"word":"adult goods"}'
```

Удалить слово:

```bash
curl -X DELETE 'http://localhost:8080/stop-list?word=adult%20goods'
```

Посмотреть stop-list:

```bash
curl http://localhost:8080/stop-list
```

## Kafka payload и решение проблемы с накрутками (антифрод)

Контракт события:

```json
{
  "query": "iphone 17",
  "user_id": "123456",
  "ip_address": "203.0.113.42",
  "event_ts": "2026-05-25T12:00:00Z"
}
```

**Решение неточности ТЗ**: В продуктовой формулировке сказано, что аналитики жалуются на накрутки от конкурентов. Если в событии передавать только текст запроса, отфильтровать спам невозможно. Поэтому я расширил контракт полями user_id и ip_address.

Rate limiter собирает ключ (actor, query), где actor — это юзер, а если его нет, то IP. Всплеск одинаковых запросов от одного actor в течение короткого окна просто отбрасывается.
Поле event_ts нужно для точной привязки события к бакету (старые события дропаются, чтобы replay из кафки не портил актуальный топ).

## Архитектура и структуры данных

### Sharded Time Buckets

Пять минут разбиваются на 300 секундных бакетов. Для каждого запроса считается FNV-1a hash, после чего запрос попадает в один из 256 шардов. У каждого шарда свой mutex и свое кольцо бакетов.

Запись события:

1. Нормализуем строку.
2. Ищем шард по `hash(query) % 256`.
3. Ищем бакет по `unix_second % 300`.
4. Если в бакете лежит старая секунда, делаем `clear(map)` и переиспользуем слот.
5. Инкрементим счетчик.

Шардирование необходимо, чтобы консьюмеры Kafka могли писать параллельно, не выстраиваясь в очередь за одним мьютексом. Лок берется только на маленький сегмент (1/256 всех данных). Кольцевой буфер дает $O(1)$ по памяти и спасает GC от необходимости постоянно удалять старые объекты.

### Background aggregation и Min-Heap

Раз в секунду агрегатор проходит по всем шардам и всем живым бакетам, собирая `map[query]count` за окно `[now-299s, now]`. Затем строит Top-K через min-heap размера `K`.

Если `M` — число уникальных запросов в пятиминутном окне, то:

- сбор частот: `O(M)`;
- поддержание кучи: `O(M log K)`;
- память кучи: `O(K)`.

Для `K = 10` или `K = 100` это гораздо лучше, чем сортировать все `M` запросов за `O(M log M)`.

### RCU на чтении

В ТЗ указано, что чтений в 10-50 раз больше, чем записи. Поэтому HTTP-хендлер не делает вычислений и не берет блокировки. Агрегатор вычисляет новый `[]top.Item` и атомарно публикует его в `atomic.Value`. Ручка чтения просто делает `cache.Load()`, отдавая результат со сложностью $O(1)$.

Агрегатор заранее считает новый `[]top.Item` и атомарно публикует его в `atomic.Value`. Read path:

```go
items := cache.Load()
```

Это `O(1)` без mutex. JSON encoding, конечно, зависит от размера ответа, но получение актуального среза константное.

### Stop-list через Copy-on-Write

Stop-list хранится как `atomic.Pointer[map[string]bool]`. На чтении сервис просто делает atomic load и lookup в map. На обновлении:

1. Копируется старая `map`.
2. Добавляется или удаляется слово.
3. Указатель атомарно заменяется.

Чтения stop-list не блокируются, что важно и для Kafka write path, и для фонового агрегатора.

## Trade-offs

- **Eventual Consistency**: Я пожертвовал строгой real-time консистентностью. Топ пересчитывается в фоне раз в секунду. Новый запрос появится в API с задержкой до 1 секунды, но зато read path выдерживает десятки тысяч RPS без единого мьютекса.

- **Очистка Rate Limiter'a (Lazy Eviction)**: Старые ключи дедупликации удаляются при очередном обращении к шарду лимитера (вызов delete под мьютексом). Итерация работает за $O(N)$. При окне в пару секунд мапа не успевает разрастись, и лок минимален. Для продакшена под жестким DDoS этот узел стоит переписать на паттерн Rotating Maps (атомарная подмена старой мапы на новую), чтобы избежать долгих циклов под блокировкой и фрагментации памяти (memory bloat) от встроенных мап. В рамках тестового я выбрал более простой и читаемый вариант.

## Локальная разработка

Запустить тесты:

```bash
go test ./...
```

Запустить benchmarks:

```bash
go test ./... -bench=. -benchmem
```

Ожидаемый важный результат: `BenchmarkGetTopNoAlloc` должен показывать `0 B/op` и `0 allocs/op`, потому что метод `GetTop()` только читает `atomic.Value`.

Запустить сервис без Docker, если Kafka доступна на `localhost:9092`:

```bash
go run ./cmd/search-now
```

Переменные окружения:

| name | default |
| --- | --- |
| `HTTP_ADDR` | `:8080` |
| `KAFKA_BROKERS` | `localhost:9092` |
| `KAFKA_TOPIC` | `search-events` |
| `KAFKA_GROUP` | `search-now` |
| `TOP_N` | `10` |
| `SHARDS` | `256` |
| `WINDOW_SECONDS` | `300` |
| `DEDUP_WINDOW` | `2s` |

## Структура проекта

```text
cmd/search-now/       main и конфиг из env
internal/api/         HTTP/JSON API
internal/kafka/       consumer и JSON-контракт события
internal/normalize/   нормализация поисковой фразы
internal/ratelimit/   in-memory антифрод-дедупликация
internal/stoplist/    dynamic stop-list через atomic.Pointer
internal/storage/     sharded ring time buckets
internal/top/         min-heap, RCU cache, background aggregator
```
