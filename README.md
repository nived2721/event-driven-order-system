# Event-Driven Order Processing System

A production-grade distributed order processing platform built with **Java 21**, **Spring Boot 3**, **Apache Kafka**, and **PostgreSQL**. Implements the **Saga orchestration pattern** for reliable distributed transactions across microservices.

## Architecture

```
┌─────────────┐     ┌──────────────────┐     ┌──────────────────┐     ┌──────────────────┐
│  API Gateway │────▶│  Order Service   │────▶│ Payment Service  │────▶│ Inventory Service│
│  (REST)      │     │  (Saga Orchestr.)│     │                  │     │                  │
└─────────────┘     └──────────────────┘     └──────────────────┘     └──────────────────┘
                           │                        │                        │
                           ▼                        ▼                        ▼
                    ┌──────────────────────────────────────────────────────────────┐
                    │                     Apache Kafka                             │
                    │  Topics: orders, payments, inventory, saga-reply, dlq        │
                    └──────────────────────────────────────────────────────────────┘
                           │                        │                        │
                           ▼                        ▼                        ▼
                    ┌────────────┐          ┌────────────┐          ┌────────────┐
                    │ PostgreSQL │          │ PostgreSQL │          │ PostgreSQL │
                    │ (Orders)   │          │ (Payments) │          │ (Inventory)│
                    └────────────┘          └────────────┘          └────────────┘
```

## Key Features

- **Saga Orchestration**: Centralized saga coordinator manages distributed transactions with compensating actions
- **Idempotent Consumers**: Deduplication via idempotency keys prevents duplicate processing
- **Exactly-Once Semantics**: Kafka transactional producers + consumer offset management
- **Schema Evolution**: Avro schemas with Schema Registry for backward-compatible message evolution
- **Dead Letter Queues**: Failed messages routed to DLQ with retry metadata
- **Observability**: Prometheus metrics, Grafana dashboards, and distributed tracing
- **Fault Tolerance**: Circuit breakers, retry with exponential backoff, graceful degradation

## Tech Stack

| Component        | Technology                          |
|-----------------|-------------------------------------|
| Language         | Java 21 (Virtual Threads)          |
| Framework        | Spring Boot 3.2                    |
| Messaging        | Apache Kafka + Confluent Schema Registry |
| Database         | PostgreSQL 16                      |
| Serialization    | Apache Avro                        |
| Monitoring       | Prometheus + Grafana               |
| Containerization | Docker + Docker Compose            |

## Quick Start

```bash
# Clone the repository
git clone https://github.com/nived2721/event-driven-order-system.git
cd event-driven-order-system

# Start all infrastructure (Kafka, PostgreSQL, Schema Registry, Prometheus, Grafana)
docker-compose up -d

# Build all services
./mvnw clean package -DskipTests

# Run services (each in a separate terminal)
java -jar order-service/target/order-service-1.0.0.jar
java -jar payment-service/target/payment-service-1.0.0.jar
java -jar inventory-service/target/inventory-service-1.0.0.jar
```

## API Endpoints

### Create Order
```bash
curl -X POST http://localhost:8080/api/orders \
  -H "Content-Type: application/json" \
  -H "Idempotency-Key: unique-key-123" \
  -d '{
    "customerId": "cust-001",
    "items": [
      { "productId": "prod-001", "quantity": 2, "price": 29.99 },
      { "productId": "prod-002", "quantity": 1, "price": 49.99 }
    ]
  }'
```

### Get Order Status
```bash
curl http://localhost:8080/api/orders/{orderId}
```

### Get Saga Status
```bash
curl http://localhost:8080/api/orders/{orderId}/saga
```

## Saga Flow

```
1. Order Created (PENDING)
   │
   ├──▶ 2. Payment Reserved
   │       │
   │       ├──▶ 3. Inventory Reserved
   │       │       │
   │       │       ├──▶ 4. Payment Confirmed ──▶ 5. Order COMPLETED ✓
   │       │       │
   │       │       └──▶ 4. Inventory Failed
   │       │               │
   │       │               └──▶ 5. Payment Rollback ──▶ 6. Order FAILED ✗
   │       │
   │       └──▶ 3. Payment Failed ──▶ 4. Order FAILED ✗
   │
   └──▶ 2. Validation Failed ──▶ Order REJECTED ✗
```

## Monitoring

- **Grafana Dashboard**: http://localhost:3000 (admin/admin)
- **Prometheus**: http://localhost:9090
- **Kafka UI**: http://localhost:8090

## Project Structure

```
event-driven-order-system/
├── docker-compose.yml
├── pom.xml (parent)
├── common/                    # Shared DTOs, Avro schemas, utilities
│   ├── src/main/avro/        # Avro schema definitions
│   └── src/main/java/
├── order-service/             # Saga orchestrator + Order API
│   └── src/main/java/
├── payment-service/           # Payment processing participant
│   └── src/main/java/
├── inventory-service/         # Inventory management participant
│   └── src/main/java/
├── monitoring/
│   ├── prometheus.yml
│   └── grafana/
└── README.md
```

## License

MIT
