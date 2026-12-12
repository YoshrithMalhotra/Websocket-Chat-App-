# StreamForge — Product Vision

**Product vision · Developer infrastructure SaaS**

> StreamForge is a managed messaging infrastructure platform that makes reliable asynchronous processing simple, accessible, and scalable for developers.

**Positioning:** Build applications. We'll handle the messaging infrastructure.

StreamForge gives developers the reliability and capabilities of distributed messaging infrastructure without the operational complexity of managing it themselves.

## What it is

StreamForge is a developer-first, cloud-based messaging and asynchronous processing platform. It lets applications reliably send, store, route, and process messages without developers building and maintaining their own messaging infrastructure.

It provides a managed message broker: developers create queues, publish messages, configure consumers, and process background tasks through simple APIs and SDKs.

## The problem

Modern applications perform many operations that don't need to happen immediately, for example:

- Processing payments and orders
- Sending emails and notifications
- Processing uploaded files and videos
- Running AI inference jobs
- Executing background tasks
- Absorbing traffic spikes without overwhelming application servers

Doing this reliably requires message brokers, persistence, retries, failure handling, monitoring, and infrastructure management. That is unnecessary complexity, particularly for indie developers and small engineering teams.

## The solution

StreamForge turns this into one managed messaging platform. Developers use it to:

| Capability | What it means |
|---|---|
| Create queues | Organize asynchronous workloads |
| Publish messages | Send tasks through APIs or SDKs |
| Consume messages | Let background workers process tasks |
| Guarantee reliability | Durable storage, acknowledgements and retries |
| Handle failures | Retry failed messages automatically; move repeatedly failing messages to dead-letter queues |
| Monitor workloads | Throughput, queue depth, processing latency and failures |
| Manage infrastructure | Configure queues, consumers, credentials and usage from a dashboard |

## Core product modules

| Module | Responsibility |
|---|---|
| StreamForge Broker | Message ingestion, storage and delivery |
| Queue Management | Queue creation and configuration |
| Producer API | Publishing messages |
| Consumer Engine | Message consumption and acknowledgement |
| Reliability Engine | Retries, persistence and dead-letter queues |
| Developer Dashboard | Monitoring and configuration |
| SDKs | Application integration |
| Cloud Control Plane | Authentication, tenants and resource management |

## Target customers

- Indie hackers and independent developers
- Early-stage SaaS startups
- Small and medium-sized engineering teams
- AI application developers
- Companies building event-driven applications

## Business model

Bootstrapped SaaS with usage-based pricing. Potential pricing dimensions:

- Monthly message volume
- Storage consumption
- Number of queues
- Concurrent consumers
- Retention period
- Advanced monitoring and reliability features

## Long-term vision

StreamForge should eventually grow from a message broker into a unified asynchronous infrastructure platform. Potential expansions:

- Managed background job processing
- Scheduled task execution
- Event streaming
- Workflow orchestration
- Event-driven automation
- Distributed task execution

## Release 1 scope

**Decision:** the first release focuses exclusively on managed message queues. Background jobs, event streaming and workflow orchestration are future expansions, not MVP requirements.

Release 1 is built in this repository. What it includes:

- Queue create / configure / delete, each with an automatic dead-letter queue
- Publish over an HTTP API, singly or in batches of 100, with optional short delays (up to 15 minutes, as in SQS)
- Pull-based consumers with long polling, explicit acknowledgement and a visibility timeout (at-least-once delivery)
- Durable storage of unacknowledged messages, with per-queue retention
- Automatic retries with exponential backoff and a per-queue max-attempts limit, then the dead-letter queue; redrive back to the source queue
- Lease extension for long-running work
- Accounts, dashboard sessions and tenant-scoped API keys
- Dashboard: queues, depth, throughput, failures, processing time, message browser, API keys, usage
- SDKs for Node.js, Python and Go, each with a worker loop
- Metering of monthly message volume, enforced per plan

**Out of scope for Release 1**
- Background job processing and scheduled tasks (beyond short publish delays)
- Event streaming, fan-out / pub-sub topics
- Workflow orchestration and automation
- Exactly-once delivery
- Push delivery to HTTP endpoints (webhooks)
- Billing integration (plans are set by an operator command for now)

## Decisions taken for Release 1

- **Delivery model:** pull-based consumers with long polling. Push delivery to HTTP endpoints, which suits serverless apps, is the strongest candidate for Release 2.
- **Delivery guarantee:** at-least-once; consumers should be idempotent.
- **Pricing at launch:** one primary dimension, messages published per month, with three tiers: Free (100,000), Pro ($29, 5M) and Scale ($199, 50M). Queue count and retention vary by tier; retries and dead-letter queues are free.
- **SDKs:** Node.js first (largest share of indie developers), Python (AI developers) and Go.
- **Server stack:** Spring Boot on Java 21. The JVM is the home of most messaging infrastructure (Kafka, Pulsar, ActiveMQ, RabbitMQ's Java tooling), virtual threads make long polling cheap, and Spring brings a mature path to Postgres, metrics and security as the product grows.
- **Storage:** a single-node SQLite store for launch; Postgres when one node is no longer enough.

## Open questions

- **Differentiation:** why choose StreamForge over existing managed queues (AWS SQS, Cloudflare Queues, Upstash QStash, Google Cloud Pub/Sub)? The answer should shape Release 2.
- **Billing provider** and how upgrades are self-served.
