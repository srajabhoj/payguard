# Phase 1 — manual testing

Bruno collection lives alongside this file (`bruno.json` + `*.bru`) — open this
`docs/requests` folder as a collection in Bruno. Plain curl equivalents below
for quick terminal checks.

Assumes `transaction-producer` is up on `localhost:8081` (per its
`application.yml`) and infra is up (`docker compose -f infra/docker-compose.yml up -d`).

## Submit a transaction

```bash
curl -i -X POST http://localhost:8081/transactions \
  -H "Content-Type: application/json" \
  -d '{
    "accountId": "acct-1001",
    "amount": 4599.00,
    "currency": "INR",
    "merchantId": "merchant-77",
    "mcc": "5812",
    "channel": "UPI",
    "geo": { "lat": 12.9716, "lon": 77.5946 },
    "timestamp": "2026-08-26T10:15:30Z"
  }'
```

## Submit a large-amount transaction (same account, different merchant)

```bash
curl -i -X POST http://localhost:8081/transactions \
  -H "Content-Type: application/json" \
  -d '{
    "accountId": "acct-1001",
    "amount": 250000.00,
    "currency": "INR",
    "merchantId": "merchant-99",
    "mcc": "6011",
    "channel": "ATM",
    "geo": { "lat": 28.7041, "lon": 77.1025 },
    "timestamp": "2026-08-26T10:16:05Z"
  }'
```

## Verify on the Kafka side

```bash
docker exec -it payguard-kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic transactions \
  --from-beginning \
  --property print.key=true
```

Or just watch it in Kafka UI: http://localhost:8090 → Topics → `transactions` → Messages.

Then check `alert-service` logs for the consumed message.
