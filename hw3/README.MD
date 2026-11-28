# HW3. Очередь Kafka

## Запуск

Из каталога `hw3` запусти стенд и посмотри логи приложений. По умолчанию продюсеры работают до остановки.

```sh
docker compose up -d --build
docker compose ps -a
docker compose logs producer-1 consumer-1
```

В Compose запускаются три брокера Kafka, PostgreSQL, три продюсера и три консьюмера. Сервис `init-topics` создаёт `events` и `events.dlt`. Сервис `init-sink` создаёт таблицы PostgreSQL.

С хоста брокеры доступны по адресам `localhost:29092`, `localhost:39092` и `localhost:49092`. Внутри Compose используются `kafka-1:19092`, `kafka-2:19092` и `kafka-3:19092`. Проверить настройки топиков можно из контейнера.

```sh
docker compose exec kafka-1 /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server kafka-1:19092 --describe --topic 'events(\.dlt)?'
```

| Переменная | Значение по умолчанию | Назначение |
| --- | --- | --- |
| `KEY_MODE` | `user_id` | Ключ сообщения. Значение `none` отправляет сообщения без ключа. |
| `EVENTS_PER_SECOND` | `20` | Скорость одного продюсера. |
| `EVENT_LIMIT` | `0` | Лимит одного продюсера. Ноль означает непрерывный поток. |
| `PROCESSING_DELAY_MS` | `30` | Задержка на одну попытку обработки. |
| `GITHUB_LOGIN` | `Murzabek0312` | Логин в первой строке `verify`. |

У каждого продюсера семь пользователей. Каждое 50-е событие помечено как ядовитое. Счётчики `seq` живут в процессе продюсера, поэтому для независимых прогонов используй разные имена проектов Compose. Порты на хосте общие, запускай прогоны по очереди.

Консьюмер читает по одному событию и синхронно коммитит следующий оффсет после записи в PostgreSQL или подтверждения записи в DLT. Уникальный индекс по `event_id` подавляет повторы, PostgreSQL увеличивает счётчик дублей в том же запросе. У новой группы `earliest` позволяет прочитать события, которые продюсеры успели отправить до первого назначения партиций.

## Проверка

Останови генерацию или дождись завершения продюсеров с `EVENT_LIMIT`. Перед запуском `verify` дождись, пока `LAG` группы `events-processor` станет нулевым для всех партиций.

```sh
docker compose stop producer-1 producer-2 producer-3
docker compose exec -T kafka-1 /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server kafka-1:19092 --describe --group events-processor
docker compose exec -T consumer-1 /app/verify
```

Для прогона с `EVENT_LIMIT=100` передай `-expected 300`. Это дополнительно проверяет, что доставлен весь запланированный объём, включая последние события пользователей. `verify` учитывает `seq` из PostgreSQL и DLT вместе. Событие в PostgreSQL считается записанным с нарушением порядка, если до него уже была записана запись с большим `seq` того же пользователя.

### Контрольный прогон

28 ноября 2026 года при `EVENT_LIMIT=100`, `EVENTS_PER_SECOND=40` и `PROCESSING_DELAY_MS=5` получились 294 записи в PostgreSQL и 6 уникальных событий в DLT. `verify -expected 300` показал 0 пропусков `seq` и 0 нарушений порядка. После сброса оффсетов группы в отдельном тестовом проекте повторное чтение увеличило счётчик отброшенных дублей до 294. Число уникальных событий осталось 300.

Остановить стенд с сохранением данных можно командой `docker compose down`.

## Эксперименты

При подготовке отчёта я использовал ИИ, чтобы сформулировать гипотезы и оформить выводы по результатам прогонов.

Скриншоты показывают сохранённый вывод команд. В первой строке каждого `verify` видны GitHub-логин и время.

### Падение консьюмера

**Гипотеза до запуска.** После истечения тайм-аута сессии партиция перейдёт оставшемуся консьюмеру. Он продолжит с последнего закоммиченного оффсета. Если процесс остановится между записью в PostgreSQL и коммитом, повторную доставку отфильтрует дедупликация. Пропусков быть не должно.

```sh
EVENT_LIMIT=800 EVENTS_PER_SECOND=35 PROCESSING_DELAY_MS=12 docker compose -p hw3-kill up -d --build
docker compose -p hw3-kill logs consumer-1 consumer-2 consumer-3
docker compose -p hw3-kill kill -s SIGKILL consumer-1
```

`consumer-1` остановился с кодом 137. Сразу после остановки у его партиции 2 был закоммиченный оффсет 141 и лаг 490. После ребаланса `consumer-3` получил партицию 2 и продолжил чтение с оффсета 141.

![Код 137 и оффсеты сразу после SIGKILL](screenshots/consumer-sigkill-terminal.png)

`verify -expected 2400` нашёл все 2400 событий. В PostgreSQL было 2352 записи, в DLT было 48. Пропусков, дублей и нарушений порядка не оказалось. Дедупликация отдельно подтверждена контрольным повторным чтением.

![Ребаланс, возобновление с оффсета 141 и результат verify](screenshots/consumer-rebalance-terminal.png)

### Остановка брокеров

**Гипотеза до запуска.** После остановки одного брокера оставшиеся два сохранят кворум KRaft. Для партиций остановленного брокера сменится лидер, а запись продолжится при двух репликах в ISR. После остановки второго брокера пропадёт кворум, а ISR не сможет удовлетворить `min.insync.replicas=2`. Подтверждённая запись остановится до восстановления. К концу прогона ожидается нулевой лаг без пропусков.

```sh
EVENT_LIMIT=1400 EVENTS_PER_SECOND=35 PROCESSING_DELAY_MS=8 docker compose -p hw3-brokers up -d --build
docker compose -p hw3-brokers stop kafka-1
docker compose -p hw3-brokers exec -T kafka-3 /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server kafka-3:19092 --describe --topic events
docker compose -p hw3-brokers stop kafka-2
docker compose -p hw3-brokers logs --tail 160 kafka-3
docker compose -p hw3-brokers start kafka-1 kafka-2
# После завершения продюсеров и обработки всех событий
docker compose -p hw3-brokers exec -T consumer-1 /app/verify -expected 4200
```

После остановки `kafka-1` лидер партиции 1 сменился с брокера 1 на брокер 2. В ISR каждой партиции осталось по две реплики. Этого хватило для `acks=all` и `min.insync.replicas=2`. Пока первый брокер был выключен, число записей в PostgreSQL выросло с 2226 до 2580.

Когда остался только `kafka-3`, Kafka записала `NotEnoughReplicasException` для `events-0` и зафиксировала тайм-аут выборов KRaft. За это время число записей в PostgreSQL осталось на уровне 2592.

![Лидеры и ISR после остановки одного брокера и ошибки после остановки второго](screenshots/brokers-outage-terminal.png)

После возврата брокеров в ISR каждой партиции снова было по три реплики. `verify -expected 4200` нашёл 4116 событий в PostgreSQL и 84 в DLT. Пропусков, дублей и нарушений порядка не было.

![Восстановленный ISR и результат verify](screenshots/brokers-recovered.png)

### Влияние ключа

**Гипотеза до запуска.** С ключом `user_id` события пользователя останутся в одной партиции и будут записаны по `seq`. Без ключа события пользователя могут пройти через разные партиции. Разная скорость обработки партиций даст нарушения порядка даже при полной доставке.

```sh
EVENT_LIMIT=1000 EVENTS_PER_SECOND=75 PROCESSING_DELAY_MS=15 KEY_MODE=user_id docker compose -p hw3-keyed up -d --build
# После завершения продюсеров и обработки всех событий
docker compose -p hw3-keyed exec -T consumer-1 /app/verify -expected 3000
docker compose -p hw3-keyed down

EVENT_LIMIT=1000 EVENTS_PER_SECOND=75 PROCESSING_DELAY_MS=15 KEY_MODE=none docker compose -p hw3-unkeyed up -d --build
# После завершения продюсеров и обработки всех событий
docker compose -p hw3-unkeyed exec -T consumer-1 /app/verify -expected 3000
```

В обоих прогонах `verify` нашёл 3000 событий, включая 60 в DLT. Пропусков `seq` и дублей не было.

| Режим | Пользователей, чьи события попали в несколько партиций | Нарушения порядка |
| --- | ---: | ---: |
| `user_id` | 0 из 21 | 0 |
| `none` | 21 из 21 | 1270 |

С ключом сообщения одного пользователя идут в одну партицию, где Kafka сохраняет их порядок. Без ключа разные сообщения пользователя попали в разные партиции, которые обрабатывались независимо. Поэтому событие с большим `seq` могло записаться в PostgreSQL раньше события с меньшим `seq`.

![Вывод verify с ключом user_id](screenshots/keys-user-id-terminal.png)

![Вывод verify без ключа в ручном прогоне](screenshots/keys-unkeyed.png)
