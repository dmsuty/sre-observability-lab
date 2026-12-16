# ДЗ 3. Метрики и алерты оформления заказа

## Где считается результат

В исходном [backend](backend/internal/obs/business_metrics.go) и на `/metrics` были счётчики склада, но не было разбивки заказов по результату оплаты. В обработчик [POST /api/orders](backend/main.go) добавлен счётчик `backend_checkout_total{result}`.

```text
gateway → backend → резерв товара → payment → банк
                  ← результат оплаты ←┘
          сохранение заказа → ответ клиенту
```

Переменная `result` меняется по ходу обработки. При выходе из обработчика отложенная функция увеличивает одну серию. Повторные обращения к payment не увеличивают число заказов. Для всех шести значений заранее создаются нулевые серии, чтобы можно было проверить отсутствие покупок до первого успеха.

| result | Что произошло |
|---|---|
| paid | Оплата прошла, заказ сохранён |
| card_declined | Банк отклонил карту |
| payment_error | Техническая ошибка при вызове payment |
| out_of_stock | Товара не хватило, до оплаты дело не дошло |
| invalid | Запрос отклонён до резерва, например нет сессии или не удалось рассчитать стоимость корзины |
| checkout_error | Ошибка резерва или сохранения после успешного платежа |

Таймаут банка, недоступность банка или БД и открытый circuit breaker требуют проверки одного пути оплаты. Они объединены в `payment_error`. При открытом breaker запрос до банка вообще не доходит, поэтому приписывать ему конкретную причину нельзя. Детали остаются в логах и трейсе. Идентификаторы пользователей, товаров и запросов не входят в метрику. На один backend приходится шесть рядов независимо от числа заказов.

## Правила и уведомления

[Правила vmalert](vmalert/alerts.yml) проверяются каждые 5 секунд. За попытку считается запрос, дошедший до резерва товара. Для долей используется сумма rate по нужному исходу, делённая на сумму rate по всем попыткам. Знаменатель ограничен снизу через `clamp_min`. При менее чем пяти попытках за минуту оба правила на долю отключены.

| Правило | Условие | for | Маршрут |
|---|---|---|---|
| CheckoutPaymentsFailing | Более 20% попыток за минуту дали payment_error | 15 с | critical → oncall-webhook |
| CheckoutZeroPurchases | За 2 минуты есть попытки, прирост paid равен нулю | 0 с | critical → oncall-webhook |
| CheckoutCardDeclinesHigh | Более 70% попыток за минуту дали card_declined | 45 с | warning → ticket-webhook |

Пороги выбраны для учебного стенда. При пяти попытках одна техническая ошибка даёт ровно 20% и не проходит строгое сравнение. Две уже требуют внимания, если превышение сохраняется 15 секунд. В числитель попадает только `payment_error`. Отказы отдельных карт ожидаемы, поэтому для них нужны явное большинство и более долгий период в 45 секунд.

Отсутствие покупок проверяется сразу по окну в две минуты. Ещё две минуты ожидания удвоили бы задержку. Когда попыток нет, условие ложно. Если после долгой тишины пришёл только один отказ, правило отсутствия покупок может сработать уже на первой проверке. Оно оценивает все продажи в скользящем окне независимо от причины. Это ограничение условия «была хотя бы одна попытка».

[Alertmanager](alertmanager/alertmanager.yml) группирует уведомления по `alertname` и `service`, чтобы объединять одинаковые симптомы у реплик одного сервиса. Для critical ожидание первой отправки равно нулю, для warning — 10 секунд. Оба канала имитирует локальный [alertreceiver](alertreceiver/main.go). Поле `receiver` показывает, куда попало уведомление. Внешние сообщения и тикеты не создаются.

## Как повторить

Команды выполняются из корня репозитория в Bash. Нужны Docker Compose, curl и Python 3. Перед первой покупкой стоит дождаться появления нулевых рядов в VictoriaMetrics. Для теста используется товар № 3 из начального каталога. Порты стенда должны быть доступны только локально. При проверке использовалась копия Compose с привязкой портов к 127.0.0.1.

```bash
docker compose up --build -d
docker compose ps
curl -s localhost:8081/metrics | grep '^backend_checkout_total'

token=$(curl -fsS localhost:8080/api/session -H 'Content-Type: application/json' \
  -d '{"name":"hw3-demo"}' | python3 -c 'import json,sys; print(json.load(sys.stdin)["token"])')

checkout() {
  curl -sS -w ' HTTP %{http_code}\n' localhost:8080/api/orders \
    -H "X-Session-Token: $token" -H "X-Request-ID: $1" \
    -H 'Content-Type: application/json' -d '{"items":[{"product_id":3,"quantity":1}]}'
}
chaos() {
  curl -fsS localhost:8083/admin/chaos -H 'Content-Type: application/json' \
    -d "{\"stage\":\"bank\",\"fail_kind\":\"$1\",\"fail_rate\":$2,\"latency_ms\":0}"
}

run=$(date +%s)
chaos card_declined 0
checkout "ok-$run"
sleep 8
chaos card_declined 1
for i in {1..20}; do checkout "card-$run-$i"; sleep 4; done
chaos card_declined 0
checkout "recovery-$run"
sleep 66
chaos issuer_timeout 1
for i in {1..35}; do checkout "timeout-$run-$i"; sleep 4; done
chaos card_declined 0
sleep 12
for i in {1..3}; do checkout "restore-$run-$i"; done
sleep 135
curl -s localhost:8081/metrics | grep -E '^backend_(checkout_total|payment_circuit_breaker_state)'
docker compose logs alertreceiver | grep Checkout
```

При прерывании опыта отключить имитацию отказов командой `chaos card_declined 0`. Состояние правил видно в [vmalert](http://localhost:8880/vmalert/alerts). Для поиска причины достаточно одного request_id. После отправки спанов в Tempo выполнить в том же терминале:

```bash
rid="timeout-$run-1"
curl -fsSG localhost:9428/select/logsql/query --data-urlencode "query=request_id:\"$rid\"" > /tmp/hw3-logs.jsonl
cat /tmp/hw3-logs.jsonl
trace=$(python3 -c 'import sys,json; print(next(r["trace_id"] for r in map(json.loads,sys.stdin) if "trace_id" in r))' < /tmp/hw3-logs.jsonl)
curl -fsS -H 'Accept: application/json' "localhost:3200/api/traces/$trace"
```

## Что показал эксперимент

Изменение счётчика проверялось до и после каждого запроса. Для каждой попытки увеличилась ровно одна серия на единицу. В [таблице запросов](evidence/requests.csv) указаны HTTP-ответ backend, изменившаяся серия и состояние breaker. В [снимках стенда](evidence/states.csv) приведены значения счётчиков и состояния правил vmalert в UTC.

| Сценарий | request_id для проверки | Наблюдение |
|---|---|---|
| Обычная покупка | `hw3-ok-1797452384591086000` | HTTP 200, paid вырос на 1, все три правила неактивны |
| Карта отклонена | `hw3-card_declined0-1797452392620670000` | payment вернул 200 с declined, backend вернул 402. После 20 отказов breaker остался закрытым |
| Таймаут банка | `hw3-issuer_timeout0-1797452539192413000` | payment вернул 504, backend вернул 402. После третьей ошибки breaker открылся |

В обоих случаях отказа покупатель получил HTTP 402. Отличие видно по внутреннему вызову. [Логи](evidence/logs.jsonl) связываются по request_id, который backend передаёт в payment через X-Request-ID. По trace_id в [экспорте Tempo](evidence/traces.jsonl) можно проследить `checkout.process → payment.request → payment.charge → bank.authorize`. Для первого таймаута у банка указан `issuer_timeout`, а в backend виден `checkout failed: payment service degraded`.

При отклонении карты банк штатно обработал запрос. [Клиент payment](backend/internal/payment/payment.go) учитывает BusinessDecline как успешный вызов для circuit breaker. За 20 последовательных отказов карт сработал только warning. При имитации таймаута после открытия breaker часть запросов отклонялась ещё до обращения к банку.

После 35 технических ошибок имитация таймаута отключена. Через 12 секунд три контрольных заказа прошли успешно. Состояние breaker после первого запроса стало half-open (1), после второго — closed (0). За весь опыт получено 5 успешных покупок, 20 отказов карты и 35 технических ошибок.

### Уведомления

Время доставки на [локальный webhook](evidence/alerts.jsonl) указано в UTC. Оно может отличаться от времени смены состояния в vmalert из-за интервала вычисления и группировки в Alertmanager.

| Алерт | Первый firing | Resolved | Получатель |
|---|---|---|---|
| CheckoutCardDeclinesHigh | 20:21:09 | 20:22:09 | ticket-webhook |
| CheckoutPaymentsFailing | 20:22:59 | 20:25:59 | oncall-webhook |
| CheckoutZeroPurchases | 20:23:24 | 20:25:24 | oncall-webhook |

В 20:25:29 пришло повторное уведомление CheckoutPaymentsFailing. После первых успешных покупок в минутном окне ещё оставались ошибки. Для первого таймаута request_id из таблицы соответствует trace_id `2812d1548ca832fddb0d62bd0db8d8fb`.

Правило отсутствия покупок отсчитывает окно от последнего успешного заказа. Последний paid перед серией таймаутов был в 20:21:13, а сбой включён в 20:22:19. Поэтому к 20:23:27 правило уже сработало. После восстановления заказов и ещё 135 секунд без трафика все три правила были неактивны.

## Вывод и SLI

Для платёжного сервиса полезно измерять долю попыток с определённым ответом банка. В этом опыте банк одобрил 5 платежей и штатно отклонил 20. Ещё 35 попыток завершились технической ошибкой. Получается (5 + 20) / 60 = 41,7% за специально созданный период сбоев. Доля оплаченных заказов за тот же период составила 5 / 60 = 8,3%. Эти показатели отвечают на разные вопросы.

Пример расчёта технического SLI за 5 минут при наличии попыток оплаты:

```promql
sum(increase(backend_checkout_total{result=~"paid|card_declined"}[5m]))
/
sum(increase(backend_checkout_total{result=~"paid|card_declined|payment_error"}[5m]))
```

При нуле попыток значение не определено. Отсутствие товара исключено, поскольку оплата не начиналась. Счётчик отражает итог checkout. При ошибке сохранения после оплаты по нему нельзя установить факт списания, потребуется сверка с payment.

## Runbook

1. В [vmalert](http://localhost:8880/vmalert/alerts) проверить имя алерта и время начала. В [VictoriaMetrics](http://localhost:8428/vmui) выполнить `sum by (result) (increase(backend_checkout_total[2m]))` и `up{job=~"backend|payment"}`. Если метрик нет, сначала проверить сбор данных.
2. При `CheckoutPaymentsFailing` найти в VictoriaLogs сообщение `checkout failed: payment service degraded`, по trace_id открыть трейс в Tempo. Если нет вызова банка, проверить `backend_payment_circuit_breaker_state` (0 — закрыт, 1 — пробный вызов, 2 — открыт). Если вызов был, проверить причины в payment и доступность его БД.
3. При `CheckoutZeroPurchases` сравнить отказы карт, технические ошибки и остатки. Проверить последние изменения checkout. Если покупки не возобновились, передать дежурному backend и команде платежей время, доли исходов и один trace_id.
4. При `CheckoutCardDeclinesHigh` проверить код банка и недавние изменения платёжного контракта, создать тикет платёжной команде. Сам по себе отказ карты не требует вызова дежурного.
5. На учебном стенде проверить `curl -s localhost:8083/admin/chaos` и вернуть fail_rate в 0. Убедиться, что растёт paid и приходят resolved. Не повторять списание вручную, не сбрасывать breaker принудительно и не удалять заказы до сверки статуса платежа.
