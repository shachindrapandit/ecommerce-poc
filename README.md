# Event-Driven E-Commerce Platform (Production-Inspired POC)

A production-inspired **Event-Driven Microservices** platform built using **Java 17**, **Spring Boot**, **Apache Kafka**, **Redis**, **Resilience4j**, **Prometheus**, and **Grafana**.

The project demonstrates how modern backend systems handle distributed transactions, asynchronous communication, resilience, caching, and observability using production-ready design patterns.

---

# Why this Project?

It demonstrates:

* Event-Driven Architecture
* Microservices
* Distributed Transactions using Saga Pattern
* Eventual Consistency
* Retry & Dead Letter Queue (DLQ)
* Circuit Breaker
* Redis Cache
* Business & Infrastructure Monitoring
* Correlation ID based Request Tracing

---

# High-Level Architecture

```text
                Client
                   │
                   ▼
             API Gateway
                   │
                   ▼
            Order Service
                   │
           Kafka (order-events)
                   │
        ┌──────────┴──────────┐
        ▼                     ▼
 Payment Service      Inventory Service
        │
        ▼
   External Payment Gateway

Micrometer → Prometheus → Grafana
                 ▲
                 │
               Redis
```

---

# Order Processing Flow

```text
Create Order
      │
      ▼
Order Service
      │
Publish OrderCreatedEvent
      │
Kafka
      │
Payment Service
      │
 ┌───────────────┐
 │ Payment OK    │────────────► Inventory Service ─────► Order Completed
 └───────────────┘
 │
 │ Payment Failed
 ▼
Retry
 │
 ▼
DLQ (after max retries)
```

---

# Key Features

* Multi-module Spring Boot microservices
* API Gateway for request routing
* Apache Kafka for asynchronous communication
* Choreography-based Saga Pattern
* Retry mechanism with Dead Letter Queue (DLQ)
* Resilience4j Circuit Breaker
* Redis Cache (Cache Aside Pattern)
* Spring Boot Actuator & Micrometer metrics
* Prometheus monitoring
* Grafana dashboards
* Correlation ID based request tracing
* Docker Compose for local infrastructure

---

# Technology Stack

| Category   | Technologies         |
| ---------- | -------------------- |
| Language   | Java 17              |
| Framework  | Spring Boot 3        |
| Gateway    | Spring Cloud Gateway |
| Messaging  | Apache Kafka         |
| Database   | H2                   |
| Cache      | Redis                |
| Resilience | Resilience4j         |
| Monitoring | Prometheus, Grafana  |
| Metrics    | Micrometer           |
| Build      | Maven                |
| Containers | Docker Compose       |

---

#  Project Structure

```text
ecommerce-poc/
│
├── api-gateway
├── common-events
├── common-utils
├── order-service
├── payment-service
├── inventory-service
├── monitoring/
└── redis/
```

---

# Running the Project

```bash
# Build
mvn clean install

# Start Kafka
docker compose up -d

# Start Redis
docker compose -f redis/docker-compose-redis.yml up -d

# Start Monitoring
docker compose -f monitoring/docker-compose-monitoring.yml up -d
```

Start the services in the following order:

1. API Gateway
2. Order Service
3. Payment Service
4. Inventory Service

Create an order:

```bash
curl -X POST http://localhost:8080/orders
```

---

#  Engineering Concepts Demonstrated

* Event-Driven Architecture
* Microservices
* Apache Kafka
* Saga Pattern
* Eventual Consistency
* Retry & Dead Letter Queue
* Circuit Breaker
* Redis Cache (Cache Aside)
* Distributed Request Tracing
* Observability
* Business Metrics
* Fault Tolerance

---

# Future Improvements

* OpenTelemetry & Jaeger
* PostgreSQL
* Kubernetes Deployment
* Outbox Pattern
* Idempotency Keys
* CI/CD Pipeline
* JWT Authentication
* Notification & Shipping Services

---

