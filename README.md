# PayGuard

Real-time transaction monitoring & fraud alerting learning project — Kafka + Spring Boot, BFSI domain.

See [docs/PLAN.md](docs/PLAN.md) for the full phased build plan.

## Prerequisites
- Java 25 and Maven 3.9.11 (pinned via `.tool-versions`, managed with `asdf`)
- Docker (for Kafka + Postgres via `infra/docker-compose.yml`)

## Running infra
```
docker compose -f infra/docker-compose.yml up -d
```
- Kafka broker: `localhost:19092` (remapped from the default 9092 to avoid clashing with other local projects)
- Kafka UI: http://localhost:8090
- Postgres: `localhost:15432` (remapped from the default 5432; db/user/pass: `payguard`)

## Building
```
mvn clean install
```

## Modules
- `payguard-common` — shared DTOs/events
- `payguard-transaction-producer` — REST API simulating transactions (port 8081)
- `payguard-fraud-detector` — Kafka Streams fraud rules (port 8082)
- `payguard-alert-service` — persists + streams alerts live (port 8083)
- `payguard-ledger-service` — writes ledger entries (port 8084)
- `payguard-load-generator` — throughput/scale testing tool
