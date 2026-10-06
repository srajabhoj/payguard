# PayGuard — Real-Time Transaction Monitoring & Fraud Alerting

A hands-on Kafka + Spring Boot project modeled on a BFSI (banking/payments) domain:
simulated card/UPI transactions flow through Kafka, get evaluated for fraud in real time
(Kafka Streams), trigger alerts, and get persisted to a ledger — with observability,
resilience, and scalability built in as explicit phases rather than afterthoughts.

## Tech baseline
- Java 25 (Temurin LTS), Maven 3.9.11 — pinned via `.tool-versions`
- Spring Boot 3.3+, Spring Kafka, Spring Kafka Streams
- Kafka (KRaft mode, no Zookeeper) via Docker Compose
- Postgres for ledger/alerts persistence
- Prometheus + Grafana for monitoring (Phase 6)
- Schema Registry + Avro (Phase 7)

## Domain model
- **Transaction**: id, accountId, amount, currency, merchantId, mcc, channel (POS/ATM/UPI/ONLINE), timestampGeo (lat/lon), timestamp
- **Account**: id, customerId, balance, homeLocation
- **Alert**: id, transactionId, ruleId, severity, reason, timestamp

## Modules (multi-module Maven)
- `payguard-common` — shared DTOs/event classes
- `payguard-gateway` — Spring Cloud Gateway, single external entry point, routes to producer + alert-service (Phase 9)
- `payguard-transaction-producer` — REST API simulating incoming transactions, publishes to `transactions` topic
- `payguard-fraud-detector` — Kafka Streams app, evaluates rules, emits to `alerts` topic
- `payguard-alert-service` — consumes `alerts`, persists to Postgres, exposes SSE stream for live alerts
- `payguard-ledger-service` — consumes `transactions`, writes ledger entries to Postgres (outbox pattern, Phase 5)
- `payguard-load-generator` — standalone producer for throughput/scale testing (Phase 3)
- `infra/` — docker-compose.yml (Kafka, Postgres, Prometheus, Grafana), Grafana dashboard JSON

## Communication model
- **Service-to-service: Kafka only.** `fraud-detector`, `alert-service`, and `ledger-service` never call each other over HTTP — they only communicate by producing/consuming Kafka topics (`transactions`, `alerts`). This is deliberate: it's what makes this an event-driven system rather than "microservices that happen to also use Kafka."
- **HTTP only at the edges:**
  - `transaction-producer` exposes a REST endpoint for external clients to submit transactions (the system's ingress).
  - `alert-service` exposes an SSE endpoint for external clients to watch live alerts (the system's egress to a UI/dashboard).
- **Gateway:** `payguard-gateway` (Spring Cloud Gateway) is the single external entry point once it exists (Phase 9), routing `/transactions/**` → producer and `/alerts/**` → alert-service. Before Phase 9, those two services are reached directly.
- **Network enforcement (Phase 12):** the app-level routing above is only a convention until deployment enforces it. On AWS, "only reachable via the gateway" is enforced at the network layer: the ALB has a single target group (the gateway); producer/alert-service get no public IP and aren't attached to the ALB at all; a security group rule allows inbound to their HTTP ports only from the gateway's security group. fraud-detector/ledger-service have no inbound HTTP rule at all — they're pure Kafka consumers with nothing to expose.

## Resilience & fault tolerance
- **HTTP boundary (Gateway → Producer, Gateway → Alert-service):** this is the one place a circuit breaker makes sense. Resilience4j (via Spring Cloud Circuit Breaker) wraps these calls with a timeout + retry + circuit breaker, falling back to a `503 Service Unavailable` (with `Retry-After`) instead of hanging or cascading failure back to the client.
- **Kafka boundary is not a circuit breaker problem** — Kafka's own client-side retry/backoff plus an **idempotent producer** (`enable.idempotence=true`, `acks=all`) is the equivalent mechanism for the producer side. Set `max.block.ms`/`request.timeout.ms` on the producer so a REST call from the gateway to producer fails fast (→ `503`) instead of blocking indefinitely if the broker is unreachable, rather than trying to wrap `KafkaTemplate.send()` in a circuit breaker.
- **Consumer idempotency (dedupe):** Kafka gives *at-least-once* delivery by default, so `alert-service` and `ledger-service` must not assume single delivery — both dedupe on a unique key (`transactionId`) via a DB unique constraint, so a redelivered/retried message doesn't create a duplicate alert or ledger entry.
- **DLQ + retry topics (Phase 5)** are the Kafka-side equivalent of "stop retrying and fail gracefully" — after N retries a message goes to a dead-letter topic instead of blocking the consumer thread forever, which is conceptually the same goal as a circuit breaker (bounded failure, no cascading stalls).
- **Saga: not needed for the current design.** Saga solves multi-step distributed transactions that need compensating rollbacks across services (e.g. reserve → charge → ship, undo on failure). Nothing here is a multi-step chain requiring compensation — each consumer processes its event independently and there's no "undo the ledger write because the alert failed" requirement. Revisit only if we add a genuinely multi-step flow later (e.g. authorize-hold → settle → release) as an optional stretch phase.

## Architecture diagram
```mermaid
flowchart LR
    subgraph External
        Client[External Client / Dashboard]
    end

    subgraph Edge
        GW[payguard-gateway<br/>Spring Cloud Gateway]
    end

    subgraph Ingestion
        PROD[payguard-transaction-producer<br/>REST]
        LOADGEN[payguard-load-generator]
    end

    subgraph Kafka["Kafka (KRaft)"]
        T1[(transactions topic)]
        T2[(alerts topic)]
    end

    subgraph Processing
        FRAUD[payguard-fraud-detector<br/>Kafka Streams]
        LEDGER[payguard-ledger-service<br/>+ outbox]
    end

    subgraph Delivery
        ALERT[payguard-alert-service<br/>REST/SSE]
    end

    subgraph Storage
        PG[(Postgres)]
    end

    subgraph Observability
        PROM[Prometheus]
        GRAF[Grafana]
        KUI[Kafka UI]
    end

    Client -->|HTTP POST /transactions| GW
    Client -->|HTTP GET /alerts/stream SSE| GW
    GW --> PROD
    GW --> ALERT
    LOADGEN -->|produce| T1
    PROD -->|produce, key=accountId| T1
    T1 --> FRAUD
    T1 --> LEDGER
    FRAUD -->|produce flagged| T2
    T2 --> ALERT
    ALERT --> PG
    LEDGER --> PG
    FRAUD -.metrics.-> PROM
    ALERT -.metrics.-> PROM
    PROM --> GRAF
    KUI -.inspect.-> T1
    KUI -.inspect.-> T2
```

## End-to-end flow (sequence)
```mermaid
sequenceDiagram
    participant C as Client
    participant GW as Gateway
    participant P as Producer
    participant K1 as Kafka: transactions
    participant F as Fraud Detector
    participant L as Ledger Service
    participant K2 as Kafka: alerts
    participant A as Alert Service
    participant DB as Postgres

    C->>GW: POST /transactions
    GW->>P: forward
    P->>K1: publish Transaction (key=accountId)
    P-->>C: 202 Accepted

    par Fraud evaluation
        K1->>F: consume
        F->>F: apply rules (amount, velocity, geo-window)
        alt suspicious
            F->>K2: publish Alert
        end
    and Ledger write
        K1->>L: consume
        L->>DB: write ledger entry (outbox pattern)
    end

    K2->>A: consume Alert
    A->>DB: persist Alert
    A->>C: push over SSE (via Gateway)
```

## Deployment architecture (target, from Phase 10 onward)
```mermaid
flowchart TB
    subgraph AWS["AWS (test account, single VPC)"]
        subgraph PublicSubnet["Public subnet"]
            ALB[Application Load Balancer<br/>TLS via ACM<br/>ONE target group: gateway only]
        end

        subgraph PrivateSubnet["Private subnets"]
            subgraph ECS["ECS Fargate cluster"]
                GWc["gateway service<br/>autoscale 2-5 tasks<br/>(CPU/RPS target tracking)"]
                PRODc["producer service<br/>autoscale N tasks<br/>no public IP"]
                FRAUDc["fraud-detector service<br/>autoscale on consumer lag"]
                ALERTc["alert-service<br/>autoscale N tasks<br/>no public IP"]
                LEDGERc["ledger-service<br/>autoscale on consumer lag"]
            end
            SD["AWS Cloud Map / ECS Service Connect<br/>internal DNS for gateway → producer/alert-service"]
            EC2K["EC2: Kafka + Postgres<br/>via docker-compose"]
        end

        ECR[(ECR image repos)]
        CW[CloudWatch metrics<br/>drives autoscaling policies]
    end
    subgraph CI["GitHub Actions"]
        BUILD[build + test + docker build]
        PUSH[push image to ECR]
        DEPLOY[update ECS services via OIDC role]
    end

    BUILD --> PUSH --> DEPLOY --> ECS
    ALB -->|only allowed target| GWc
    GWc -.resolves via.-> SD
    SD --> PRODc
    SD --> ALERTc
    GWc -.SG: gateway-sg allowed only.-> PRODc
    GWc -.SG: gateway-sg allowed only.-> ALERTc
    PRODc --> EC2K
    FRAUDc --> EC2K
    LEDGERc --> EC2K
    ALERTc --> EC2K
    ALERTc --> EC2K
    PRODc & FRAUDc & ALERTc & LEDGERc -.-> CW
```
Key enforcement points, not just app-level convention:
- **ALB → gateway only.** Producer and alert-service are never ALB targets and have no public IP; the only way in from outside the VPC is through the gateway.
- **Security groups, not just routes.** Producer/alert-service security groups allow inbound on their app port **only from the gateway's security group** — even something inside the VPC can't reach them directly unless it *is* the gateway.
- **Service discovery, not hardcoded IPs.** Fargate tasks get dynamic IPs on every scale event/deploy; the gateway resolves producer/alert-service via Cloud Map/Service Connect DNS names, not static addresses.
- **Independent autoscaling.** Each service scales on its own signal: gateway on request rate/CPU, fraud-detector/ledger-service on consumer lag (a custom CloudWatch metric), producer/alert-service on CPU or request rate.
- **Kafka stays self-hosted** (EC2 + docker-compose) rather than AWS MSK, keeping AWS cost/complexity focused on the CI/CD and ECS learning goal rather than adding a managed-Kafka bill and new config surface for a test project.
- **Admin tools (Kafka UI, Prometheus, Grafana)** are intentionally *not* in this diagram's public path — they stay reachable only via SSH tunnel/VPN to the EC2 box, never through the ALB.

---

## Phase 0 — Scaffold (next step)
Multi-module Maven skeleton, docker-compose for Kafka (KRaft) + Postgres, empty Spring Boot apps that start and connect.

- **You code:** nothing yet — review structure once scaffolded, confirm it all boots (`docker compose up`, each module starts).
- **I scaffold:** POM structure, docker-compose.yml, application.yml skeletons, module boilerplate.

## Phase 1 — Core produce/consume
`transaction-producer` publishes JSON transactions (keyed by `accountId`) to `transactions` topic. A bare-bones consumer in `alert-service` logs them.

- **You code:** the `@KafkaListener` consumer method, producer config (acks, key/value serializers), the REST endpoint that accepts a transaction and sends it — this is where the core producer/consumer API sinks in.
- **I scaffold:** DTO classes, docker-compose topic creation script, Postman/curl examples.
- **Concepts learned:** topics, partitions, keys & ordering guarantees, serializers, `@KafkaListener` vs `KafkaTemplate`.

## Phase 2 — Consumer groups & rebalancing
Run 3 instances of `alert-service` in the same consumer group; observe partition assignment and rebalancing when you kill/restart an instance.

- **You code:** consumer group config, running multiple instances (different ports), observing logs during rebalance; write down what you observe.
- **I scaffold:** a script to spin up N instances via docker-compose `--scale`.
- **Concepts learned:** consumer groups, partition assignment strategies, rebalance triggers.

## Phase 3 — Scalability & load testing (explicit phase)
Increase `transactions` topic partitions, run `load-generator` at increasing throughput (e.g. 100 → 5,000 msgs/sec), scale `fraud-detector` and `alert-service` instances horizontally, and watch consumer lag under load.

- **You code:** the load-generator's throughput ramp logic, partition count decisions (and why), scaling consumers up/down and observing lag recovery.
- **I scaffold:** basic load-generator skeleton, a lag-monitoring script (`kafka-consumer-groups.sh` wrapper) if you don't want to write it by hand.
- **Concepts learned:** partition count vs. max parallelism, consumer lag, horizontal scaling limits, backpressure.

## Phase 4 — Kafka Streams fraud rules
`fraud-detector` rewritten with Kafka Streams: tumbling/sliding window aggregations for velocity rules (e.g. >5 txns/min/account), plus stateless rules (amount threshold, new-merchant-large-amount).

- **You code:** the Streams topology itself (this is the core learning payload of the whole project) — `KStream`/`KTable`, windowed aggregation, joins if you add account enrichment.
- **I scaffold:** test harness (`TopologyTestDriver`) setup boilerplate so you can focus on topology logic, not JUnit ceremony.
- **Concepts learned:** stream processing, state stores, windowing, exactly-once semantics in Streams.

## Phase 5 — Reliability: DLQ, retries, idempotency, transactional outbox
Malformed/failing messages go to a dead-letter topic with retry backoff. `ledger-service` writes to Postgres + Kafka atomically via the outbox pattern (no dual-write inconsistency). `alert-service`/`ledger-service` dedupe on a unique key so retried/redelivered messages don't create duplicates.

- **You code:** the outbox table + relay logic, DLQ error handler wiring, retry topic config, the unique-constraint dedupe logic on `transactionId` in alert-service/ledger-service.
- **I scaffold:** Postgres schema/migration files (Flyway), boilerplate outbox poller if you want to skip writing that from scratch.
- **Concepts learned:** at-least-once vs exactly-once tradeoffs, dual-write problem, DLQ patterns, Kafka transactions API, consumer idempotency/dedupe.

## Phase 6 — Observability
Micrometer + Prometheus metrics for both app-level (alerts/sec, fraud rule hit rate) and Kafka-level (consumer lag, throughput, rebalance count) metrics. Grafana dashboard.

- **You code:** custom Micrometer metrics/counters in fraud-detector and alert-service.
- **I scaffold:** Prometheus/Grafana docker-compose wiring, starter dashboard JSON (you'll extend it).
- **Concepts learned:** JMX exporter, Micrometer registry, what "good" Kafka monitoring looks like.

## Phase 7 — Schema evolution
Swap JSON for Avro + Confluent Schema Registry; evolve the Transaction schema (add a field) without breaking consumers.

- **You code:** the Avro schema file, the backward-compatible evolution itself, testing old-consumer/new-producer compatibility.
- **I scaffold:** Maven Avro codegen plugin config, Schema Registry docker-compose service.
- **Concepts learned:** schema compatibility modes, why schema registries exist.

## Phase 8 — Multi-broker cluster & chaos
Move docker-compose from 1 broker to a 3-broker KRaft cluster, set replication factor 3 / min.insync.replicas 2, kill a broker mid-load-test and observe leader election + no data loss.

- **You code:** the replication/ISR config decisions, running the chaos test and documenting what happened to in-flight consumers/producers.
- **I scaffold:** the 3-broker docker-compose topology (networking/ports boilerplate).
- **Concepts learned:** replication, leader election, durability guarantees, real scalability/HA tradeoffs.

## Phase 9 — API Gateway & HTTP resilience
Add `payguard-gateway` (Spring Cloud Gateway) as the single external entry point: routes `/transactions/**` to producer, `/alerts/**` to alert-service. Wrap both routes with Resilience4j (timeout, retry, circuit breaker) so a slow/down downstream degrades gracefully instead of hanging or cascading.

- **You code:** the route/predicate/filter config, at least one custom filter (e.g. request logging or rate limiting), and the Resilience4j circuit breaker + timeout + fallback config for both routes.
- **I scaffold:** module pom/bootstrap class.
- **Concepts learned:** API gateway pattern, path-based routing, circuit breaker/timeout/fallback design, where cross-cutting concerns (rate limiting, auth, resilience) belong in an event-driven system that's mostly not HTTP.

## Phase 10 — Containerize the apps
A `Dockerfile` per module (multi-stage build: Maven build stage → slim JRE runtime stage), plus a full `docker-compose.yml` that runs *all* apps and infra together locally.

- **You code:** write the first Dockerfile from scratch (multi-stage build, layering for cache efficiency) — then apply the same pattern to the rest.
- **I scaffold:** `.dockerignore`, wiring the full docker-compose once your Dockerfile pattern exists.
- **Concepts learned:** multi-stage builds, image layering/caching, JVM container sizing (heap vs container memory limits).

## Phase 11 — CI with GitHub Actions
A workflow that runs on every push/PR: `mvn verify` across all modules, then builds (not yet pushes) each Docker image to confirm they build cleanly.

- **You code:** the GitHub Actions workflow YAML — triggers, job matrix per module or single job, caching Maven deps, the build steps themselves. This is the actual CI/CD hands-on practice you asked for.
- **I scaffold:** nothing new — this phase is intentionally yours; I'll review/debug with you rather than write it.
- **Concepts learned:** GitHub Actions syntax (triggers, jobs, steps, caching), CI as a gate before merge.

## Phase 12 — AWS deploy (ECS Fargate) + CD
Provision AWS test infra: ECR repos, an ECS Fargate cluster/services, an ALB with a single target group (gateway only), private-subnet placement + security groups locking producer/alert-service to gateway-only access, Cloud Map/Service Connect for internal service discovery, per-service autoscaling policies, and an EC2 instance running Kafka + Postgres via the same docker-compose from Phase 0/10. Extend the GitHub Actions workflow to push images to ECR and update ECS services on merge to `main`.

- **You code:** the ECS task definitions/services, ALB target group + listener rules (gateway only), the security group rules restricting producer/alert-service inbound to the gateway's security group, the Cloud Map/Service Connect namespace + service registration, autoscaling policies (CPU/RPS for gateway/producer/alert-service, consumer-lag-based for fraud-detector/ledger-service), and the GitHub Actions deploy job (OIDC role assumption, `aws ecr` login, `aws ecs update-service`).
- **I scaffold:** IaC skeleton (Terraform, or plain AWS CLI scripts — we'll decide when we reach this phase) so you're not hand-clicking the whole AWS console, while you still make and understand every infra decision.
- **Concepts learned:** container registries, ECS task/service model, ALB routing, security-group-based network isolation, service discovery for dynamic container IPs, custom-metric autoscaling, OIDC-based GitHub-to-AWS auth (no long-lived AWS keys in CI), continuous deployment.
- **Open decision (revisit at this phase):** Terraform/CDK vs. manual console setup vs. plain AWS CLI in the workflow — tradeoff between IaC learning value and setup time.

## Phase 13 — Ship
Final README pass (diagrams already live in this doc), first push to your `srajabhoj` GitHub account, tag `v0.1.0`.

- **You code:** nothing new conceptually — this is packaging/documentation.
- **I scaffold:** README polish, `.gitignore` review.

---

## Working agreement
- **Spec-driven phases.** Before any scaffolding or coding for a phase, write detailed spec(s) in `docs/specs/phase-N-*.md` (functional spec + a mandatory test spec covering unit and integration test cases) and get sign-off. See the `phase-spec` skill (`.claude/skills/phase-spec/`) for the exact template and workflow.
- We go phase by phase — I won't scaffold ahead of the phase we're on.
- Within each phase, "You code" items are yours to write by hand (that's where the learning is); ping me for review/debugging, not for me to write it for you.
- "I scaffold" items are boilerplate/infra I'll generate so you're not stuck on plumbing instead of Kafka concepts.
- Every phase should end in a runnable state (`docker compose up` + relevant module(s) started) before moving to the next.
- **Handholding on "You code" items:** we don't just hand you a checklist and disappear. For each "You code" item, when we reach it: I explain the concept first, we break it into small sub-steps, you write each sub-step, I review/give feedback before moving to the next. No example/reference code is written upfront for these — it's introduced step-by-step, in-phase, right when you need it, not batched at the start.
