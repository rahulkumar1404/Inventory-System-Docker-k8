# 🏪 Inventory Management System — Microservices Backend

> A production-grade, cloud-native **Spring Boot 3 Microservices** backend built with Java 21, featuring event-driven communication, distributed tracing, circuit breaking, and OAuth2 security.

---

## 📑 Table of Contents

- [Project Overview](#-project-overview)
- [Architecture Overview](#-architecture-overview)
- [Microservices](#-microservices)
  - [API Gateway](#1-api-gateway)
  - [Product Service](#2-product-service)
  - [Order Service](#3-order-service)
  - [Inventory Service](#4-inventory-service)
  - [Notification Service](#5-notification-service)
- [Service Communication](#-service-communication)
- [Data Models & Database Design](#-data-models--database-design)
- [Kafka Event Flow](#-kafka-event-flow)
- [Security Architecture](#-security-architecture)
- [Observability Stack](#-observability-stack)
- [Infrastructure & Ports](#-infrastructure--ports)
- [Tech Stack](#-tech-stack)
- [Running the Project](#-running-the-project)
- [API Endpoints](#-api-endpoints)
- [Project Structure](#-project-structure)
- [Complete Request Flow Example](#-complete-request-flow-example)

---

## 🔍 Project Overview

This system is a fully distributed **Inventory Management & Order Processing** backend composed of **5 independent microservices**. Each service owns its own database, communicates over well-defined interfaces, and is observable through a unified monitoring stack.

| Property | Value |
|---|---|
| Language | Java 21 |
| Framework | Spring Boot 3.2.4 |
| Cloud Framework | Spring Cloud 2023.0.1 |
| Build Tool | Maven (Multi-module) |
| Containerization | Docker + Kubernetes (Kind) |

---

## 🏛️ Architecture Overview

```
                          ┌──────────────────────────────────┐
                          │           CLIENTS                │
                          │  (Browser / Postman / Frontend)  │
                          └────────────────┬─────────────────┘
                                           │ HTTPS
                                           ▼
                          ┌──────────────────────────────────┐
                          │          API GATEWAY             │
                          │         port :9000               │
                          │  ┌──────────────────────────┐    │
                          │  │  Spring Cloud Gateway MVC │    │
                          │  │  OAuth2 Resource Server   │    │
                          │  │  JWT Validation           │    │
                          │  │  Resilience4J CB/Retry    │    │
                          │  │  Swagger Aggregation      │    │
                          │  └──────────────────────────┘    │
                          └────┬────────┬──────────┬─────────┘
                               │        │          │
                    /api/product   /api/order   /api/inventory
                               │        │          │
              ┌────────────────┘        │          └────────────────┐
              ▼                         ▼                           ▼
  ┌──────────────────┐     ┌─────────────────────┐     ┌────────────────────┐
  │  PRODUCT SERVICE │     │    ORDER SERVICE    │     │ INVENTORY SERVICE  │
  │    port :8080    │     │     port :8081      │────►│    port :8082      │
  │                  │     │                     │ HTTP│                    │
  │  Spring Data     │     │  Spring Data JPA    │(CB) │  Spring Data JPA   │
  │  MongoDB         │     │  MySQL              │     │  MySQL             │
  │                  │     │  Flyway Migrations  │     │  Flyway Migrations │
  └────────┬─────────┘     └──────────┬──────────┘     └────────┬───────────┘
           │                          │                          │
           ▼                          │ Kafka Publish            ▼
      ┌─────────┐                     │ (Avro)              ┌─────────┐
      │ MongoDB │                     ▼                     │  MySQL  │
      │ :27017  │       ┌───────────────────────────┐      │  :3306  │
      └─────────┘       │    Apache Kafka :9092     │      │ (inv_db)│
                        │    Topic: order-placed    │      └─────────┘
                        │    Schema Registry :8085  │
                        └──────────────┬────────────┘
                                       │ Kafka Subscribe
                                       ▼
                        ┌─────────────────────────┐
                        │   NOTIFICATION SERVICE  │
                        │       port :8083        │
                        │                         │
                        │  Kafka Consumer (Avro)  │
                        │  JavaMailSender         │
                        │  Mailtrap SMTP          │
                        └─────────────────────────┘


                    ╔══════════════════════════════════════════════╗
                    ║          IDENTITY & SECURITY                 ║
                    ║  Keycloak :8181                              ║
                    ║  Realm: spring-microservices-security-realm ║
                    ║  JWT Issuer → API Gateway validates tokens  ║
                    ╚══════════════════════════════════════════════╝

                    ╔══════════════════════════════════════════════╗
                    ║           OBSERVABILITY STACK                ║
                    ║  Prometheus :9090  → Metrics scraping        ║
                    ║  Grafana Tempo :3110 → Distributed Tracing   ║
                    ║  Loki :3100       → Log aggregation          ║
                    ║  Grafana :3000    → Unified Dashboard        ║
                    ╚══════════════════════════════════════════════╝
```

---

## 🛠️ Microservices

### 1. API Gateway

| Property | Value |
|---|---|
| Port | `9000` |
| Module | `api-gateway` |
| Base Package | `com.techie.microservices.gateway` |

**Responsibilities:**
- Single entry point for all client requests
- **JWT Authentication** via Spring Security OAuth2 Resource Server (validates tokens against Keycloak)
- **Route Management** using Spring Cloud Gateway MVC:
  - `GET/POST /api/product` → Product Service (`:8080`)
  - `POST /api/order` → Order Service (`:8081`)
  - `GET /api/inventory` → Inventory Service (`:8082`)
- **Circuit Breaker** via Resilience4J (fallback: `503 Service Unavailable`)
- **Unified Swagger UI** aggregating OpenAPI docs from all 3 services at `/swagger-ui.html`
- CORS configuration allowing GET, POST, PUT, DELETE, OPTIONS, HEAD

**Resilience4J Configuration:**
```
Circuit Breaker  → sliding window: 10 calls, failure threshold: 50%, wait: 5s
Timeout          → 3 seconds
Retry            → max 3 attempts, wait 2s between retries
```

**Free (unauthenticated) URLs:**
```
/swagger-ui.html, /swagger-ui/**, /v3/api-docs/**, /aggregate/**, /actuator/prometheus
```

---

### 2. Product Service

| Property | Value |
|---|---|
| Port | `8080` |
| Module | `product-service` |
| Database | MongoDB (database: `product-service`) |
| Base Package | `com.techie.microservices.product` |

**Responsibilities:**
- Manages the product catalog
- Persists product data to **MongoDB** (`product` collection)
- Exposes RESTful endpoints for product CRUD

**Layers:**
```
ProductController → ProductService → ProductRepository (MongoRepository)
```

**Domain Model:**
```java
@Document("product")
Product {
  String id         // MongoDB ObjectId
  String name
  String description
  String skuCode    // Stock Keeping Unit (links to Inventory)
  BigDecimal price
}
```

---

### 3. Order Service

| Property | Value |
|---|---|
| Port | `8081` |
| Module | `order-service` |
| Database | MySQL — `order_service` database |
| Base Package | `com.techie.microservices.order` |

**Responsibilities:**
- Handles order placement
- **Synchronously** checks stock with Inventory Service before saving
- **Asynchronously** publishes `OrderPlacedEvent` to Kafka after a successful order
- Uses **Flyway** for schema management

**Order Placement Flow:**
```
POST /api/order
      │
      ▼
OrderController.placeOrder()
      │
      ▼
OrderService.placeOrder()
      │
      ├──► InventoryClient.isInStock(skuCode, quantity)  ← HTTP GET to :8082
      │         [Resilience4J CircuitBreaker + Retry]
      │
      ├── [In Stock = TRUE]
      │         ├── Save Order to MySQL
      │         └── KafkaTemplate.send("order-placed", OrderPlacedEvent)
      │
      └── [In Stock = FALSE]
                └── throw RuntimeException("Product not in stock")
```

**InventoryClient** (Declarative HTTP via Spring `RestClient` + `HttpServiceProxyFactory`):
```java
@GetExchange("/api/inventory")
@CircuitBreaker(name = "inventory", fallbackMethod = "fallbackMethod")
@Retry(name = "inventory")
boolean isInStock(@RequestParam String skuCode, @RequestParam Integer quantity);
```

**Domain Model:**
```java
@Entity @Table("t_orders")
Order {
  Long id            // AUTO_INCREMENT PK
  String orderNumber // UUID
  String skuCode
  BigDecimal price   // unit_price × quantity
  Integer quantity
}
```

**OrderRequest DTO:**
```java
record OrderRequest(
  Long id, String orderNumber, String skuCode,
  BigDecimal price, Integer quantity,
  UserDetails userDetails   // record UserDetails(String email, String firstName, String lastName)
)
```

---

### 4. Inventory Service

| Property | Value |
|---|---|
| Port | `8082` |
| Module | `inventory-service` |
| Database | MySQL — `inventory_service` database |
| Base Package | `com.techie.microservices.inventory` |

**Responsibilities:**
- Single-purpose service: stock availability checking
- Uses **Flyway** for schema + seed data management

**Flyway Migrations:**
- `V1__init.sql` — Creates `t_inventory` table
- `V2__add_inventory.sql` — Seeds initial stock (100 units each):
  - `iphone_15`, `pixel_8`, `galaxy_24`, `oneplus_12`

**Domain Model:**
```java
@Entity @Table("t_inventory")
Inventory {
  Long id        // AUTO_INCREMENT PK
  String skuCode
  Integer quantity
}
```

**Repository Custom Query:**
```java
boolean existsBySkuCodeAndQuantityIsGreaterThanEqual(String skuCode, Integer quantity);
```

---

### 5. Notification Service

| Property | Value |
|---|---|
| Port | `8083` |
| Module | `notification-service` |
| Message Broker | Apache Kafka (topic: `order-placed`) |
| SMTP | Mailtrap sandbox SMTP |
| Base Package | `com.techie.microservices.notification` |

**Responsibilities:**
- Pure **event-driven** consumer — no REST API
- Listens to the `order-placed` Kafka topic
- Deserializes Avro-encoded `OrderPlacedEvent`
- Sends a confirmation email to the customer via `JavaMailSender`

**Consumer Configuration:**
```properties
group-id               = notification-service
value-deserializer     = KafkaAvroDeserializer
schema.registry.url    = http://127.0.0.1:8085
specific.avro.reader   = true
```

**Email Template:**
```
Subject: "Your Order with OrderNumber {orderNumber} is placed successfully"
Body:    Hi {firstName} {lastName},
         Your order with order number {orderNumber} is now placed successfully.
```

---

## 🔗 Service Communication

### Synchronous Communication (HTTP)

```
Order Service ──[RestClient + CircuitBreaker]──► Inventory Service
              GET /api/inventory?skuCode=X&quantity=Y
              Returns: boolean (true/false)
```

- Implemented using Spring 6 `RestClient` with declarative `@HttpExchange` interface
- Resilience4J **Circuit Breaker** + **Retry** protects against Inventory Service failures
- Connect/Read timeout: **3 seconds**
- Fallback returns `false` (treats as out-of-stock) on failure

### Asynchronous Communication (Kafka)

```
Order Service ──[KafkaTemplate]──► Kafka Topic: "order-placed" ──► Notification Service
              Serialization: Apache Avro + Confluent Schema Registry
```

**Avro Schema (`OrderPlacedEvent`):**
```json
{
  "type": "record",
  "name": "OrderPlacedEvent",
  "namespace": "com.techie.microservices.order.event",
  "fields": [
    { "name": "orderNumber", "type": "string" },
    { "name": "email",       "type": "string" },
    { "name": "firstName",   "type": "string" },
    { "name": "lastName",    "type": "string" }
  ]
}
```

---

## 🗄️ Data Models & Database Design

### MongoDB — Product Service

```
Collection: product
┌────────────────────────────────┐
│ _id         : ObjectId         │
│ name        : String           │
│ description : String           │
│ skuCode     : String           │
│ price       : Decimal128       │
└────────────────────────────────┘
```

### MySQL — Order Service

```sql
CREATE TABLE t_orders (
  id           BIGINT AUTO_INCREMENT PRIMARY KEY,
  order_number VARCHAR(255),   -- UUID
  sku_code     VARCHAR(255),
  price        DECIMAL(19,2),  -- unit_price × quantity
  quantity     INT
);
```

### MySQL — Inventory Service

```sql
CREATE TABLE t_inventory (
  id        BIGINT AUTO_INCREMENT PRIMARY KEY,
  sku_code  VARCHAR(255),
  quantity  INT
);

-- Seed Data
INSERT INTO t_inventory (sku_code, quantity) VALUES
  ('iphone_15',  100),
  ('pixel_8',    100),
  ('galaxy_24',  100),
  ('oneplus_12', 100);
```

---

## 📨 Kafka Event Flow

```
                    ┌──────────────────────────────────────────┐
                    │           ORDER SERVICE                  │
                    │                                          │
                    │  1. Check stock → Inventory Service      │
                    │  2. Save order  → MySQL                  │
                    │  3. Publish     → Kafka "order-placed"   │
                    │     (Avro serialized via Schema Registry)│
                    └──────────────────┬───────────────────────┘
                                       │
                              Kafka broker :9092
                              Topic: order-placed
                              Schema Registry: :8085
                                       │
                    ┌──────────────────▼───────────────────────┐
                    │        NOTIFICATION SERVICE              │
                    │                                          │
                    │  @KafkaListener(topics = "order-placed") │
                    │  Deserialize Avro → OrderPlacedEvent     │
                    │  Send confirmation email via SMTP        │
                    └──────────────────────────────────────────┘
```

---

## 🔐 Security Architecture

```
Client
  │
  │  JWT Bearer Token
  ▼
API Gateway (:9000)
  │
  │  Validates JWT against Keycloak JWKS endpoint
  │  Realm: spring-microservices-security-realm
  │  Issuer: http://localhost:8181/realms/spring-microservices-security-realm
  ▼
  ├── Public routes (no auth required):
  │       /swagger-ui.html, /aggregate/**, /actuator/prometheus
  │
  └── Protected routes (JWT required):
          /api/product, /api/order, /api/inventory

Keycloak (:8181)
  ├── MySQL backend (keycloak-mysql)
  ├── Admin: admin/admin
  └── Realm config auto-imported from: docker/keycloak/realms/realm-export.json
```

---

## 📊 Observability Stack

All 5 services expose metrics via **Spring Boot Actuator** and use **Micrometer** for instrumentation.

```
┌──────────────────────────────────────────────────────────────────────┐
│                        OBSERVABILITY PIPELINE                        │
│                                                                      │
│  Each Service                                                        │
│  ┌─────────────────────────┐                                         │
│  │  Actuator /prometheus   │──────► Prometheus (:9090)               │
│  │  Micrometer + Brave     │──────► Grafana Tempo (:3110)            │
│  │  Loki4J Logback Appender│──────► Loki (:3100)                     │
│  └─────────────────────────┘                                         │
│                                  Metrics │ Traces │ Logs             │
│                                          ▼        ▼      ▼           │
│                              ┌──────────────────────────────────┐    │
│                              │       Grafana (:3000)            │    │
│                              │  Unified dashboards & alerts     │    │
│                              └──────────────────────────────────┘    │
└──────────────────────────────────────────────────────────────────────┘
```

| Tool | Purpose | Port | Scrape/Push Target |
|---|---|---|---|
| **Prometheus** | Metrics collection | `9090` | `/actuator/prometheus` on each service |
| **Grafana Tempo** | Distributed tracing | `3110` | Zipkin protocol push from Brave |
| **Loki** | Log aggregation | `3100` | Loki4J logback appender push |
| **Grafana** | Visualization | `3000` | Reads from Prometheus, Tempo, Loki |

**Tracing:** 100% sampling rate (`management.tracing.sampling.probability=1.0`) across all services.

---

## 🌐 Infrastructure & Ports

| Service | Image | Port | Purpose |
|---|---|---|---|
| **API Gateway** | Custom Spring Boot | `9000` | Routing, Auth, Circuit Breaker |
| **Product Service** | Custom Spring Boot | `8080` | Product catalog |
| **Order Service** | Custom Spring Boot | `8081` | Order management |
| **Inventory Service** | Custom Spring Boot | `8082` | Stock checking |
| **Notification Service** | Custom Spring Boot | `8083` | Email notifications |
| **MongoDB** | `mongo:7.0.5` | `27017` | Product data store |
| **MySQL** | `mysql:8.3.0` | `3306` | Order + Inventory data store |
| **Keycloak** | `keycloak:24.0.1` | `8181` | Identity Provider |
| **Keycloak MySQL** | `mysql:8` | — | Keycloak backend DB |
| **Kafka Broker** | `cp-kafka:7.5.0` | `9092` | Message broker |
| **Zookeeper** | `cp-zookeeper:7.5.0` | `2181` | Kafka coordination |
| **Schema Registry** | `cp-schema-registry:7.5.0` | `8085` | Avro schema management |
| **Kafka UI** | `provectuslabs/kafka-ui` | `8086` | Kafka management UI |
| **Loki** | `grafana/loki:main` | `3100` | Log storage |
| **Prometheus** | `prom/prometheus:v2.46.0` | `9090` | Metrics storage |
| **Grafana Tempo** | `grafana/tempo:2.2.2` | `3110` | Trace storage |
| **Grafana** | `grafana/grafana:10.1.0` | `3000` | Observability dashboard |

---

## 🧰 Tech Stack

### Core
| Technology | Version | Usage |
|---|---|---|
| Java | 21 | Language |
| Spring Boot | 3.2.4 | Application framework |
| Spring Cloud | 2023.0.1 | Microservices patterns |
| Maven | 3.x | Build & dependency management |
| Lombok | latest | Boilerplate reduction |

### Service-Specific
| Technology | Services | Purpose |
|---|---|---|
| Spring Cloud Gateway MVC | API Gateway | Routing & filtering |
| Spring Data MongoDB | Product Service | NoSQL persistence |
| Spring Data JPA | Order, Inventory | SQL persistence |
| Flyway | Order, Inventory | DB schema migrations |
| MySQL Connector/J | Order, Inventory | JDBC driver |
| Spring Kafka | Order, Notification | Kafka producer/consumer |
| Apache Avro 1.11.3 | Order, Notification | Binary serialization |
| Confluent Avro Serializer 7.6.0 | Order, Notification | Schema-backed Kafka ser/des |
| Spring Mail | Notification | Email sending |
| Spring Security OAuth2 RS | API Gateway | JWT validation |
| Resilience4J | API Gateway, Order | Circuit breaker, retry, timeout |
| SpringDoc OpenAPI 2.5.0 | All services | Swagger UI & API docs |

### Observability
| Technology | Purpose |
|---|---|
| Micrometer | Metrics facade |
| Micrometer Brave Bridge | Distributed tracing |
| Zipkin Reporter Brave | Trace export to Tempo |
| Micrometer Prometheus Registry | Metrics export |
| Loki4J Logback Appender | Log push to Loki |
| Datasource Micrometer (inventory) | JDBC query tracing |

### Testing
| Technology | Services | Purpose |
|---|---|---|
| Testcontainers (MongoDB) | Product | Integration tests |
| Testcontainers (MySQL) | Order, Inventory | Integration tests |
| Testcontainers (Kafka) | Order, Notification | Integration tests |
| WireMock (Spring Cloud Contract) | Order | Stub Inventory Service |
| REST Assured | Product, Order, Inventory | HTTP endpoint testing |

---

## 🚀 Running the Project

### Docker Compose (Local)

```bash
# Start all infrastructure (databases, kafka, keycloak, observability)
docker-compose up -d

# Start individual services (run from each module's directory)
# In separate terminals:
cd product-service      && mvn spring-boot:run
cd order-service        && mvn spring-boot:run
cd inventory-service    && mvn spring-boot:run
cd notification-service && mvn spring-boot:run
cd api-gateway          && mvn spring-boot:run
```

### Build All Docker Images

```bash
# From root directory
mvn spring-boot:build-image -DdockerPassword=YOUR_DOCKER_HUB_PASSWORD
```

### Kubernetes (Kind)

```bash
# Create Kind cluster
cd k8s/kind
sh create-kind-cluster.sh

# Load images
sh kind-load.sh

# Apply infrastructure manifests
kubectl apply -f k8s/manifests/infra/

# Apply application manifests
kubectl apply -f k8s/manifests/applications/

# Delete cluster
sh delete-kind-cluster.sh
```

---

## 📋 API Endpoints

All endpoints are accessed through the **API Gateway** at `http://localhost:9000`.

> **Note:** All requests (except Swagger URLs) require a valid JWT `Bearer` token in the `Authorization` header.

### Product Service

| Method | Endpoint | Description | Body |
|---|---|---|---|
| `POST` | `/api/product` | Create a new product | `ProductRequest` JSON |
| `GET` | `/api/product` | Get all products | — |

**ProductRequest:**
```json
{
  "name": "iPhone 15",
  "description": "Apple iPhone 15",
  "skuCode": "iphone_15",
  "price": 999.99
}
```

### Order Service

| Method | Endpoint | Description | Body |
|---|---|---|---|
| `POST` | `/api/order` | Place an order | `OrderRequest` JSON |

**OrderRequest:**
```json
{
  "skuCode": "iphone_15",
  "price": 999.99,
  "quantity": 1,
  "userDetails": {
    "email": "user@example.com",
    "firstName": "John",
    "lastName": "Doe"
  }
}
```

### Inventory Service

| Method | Endpoint | Description | Params |
|---|---|---|---|
| `GET` | `/api/inventory` | Check stock availability | `skuCode`, `quantity` |

**Example:**
```
GET /api/inventory?skuCode=iphone_15&quantity=5
Response: true / false
```

### Swagger UI (Aggregated)

| URL | Description |
|---|---|
| `http://localhost:9000/swagger-ui.html` | Unified Swagger UI for all services |
| `http://localhost:9000/aggregate/product-service/v3/api-docs` | Product Service OpenAPI spec |
| `http://localhost:9000/aggregate/order-service/v3/api-docs` | Order Service OpenAPI spec |
| `http://localhost:9000/aggregate/inventory-service/v3/api-docs` | Inventory Service OpenAPI spec |

---

## 📁 Project Structure

```
Inventory_Management_System/
├── pom.xml                          # Parent POM (multi-module)
├── docker-compose.yml               # Full local infrastructure
│
├── api-gateway/                     # Port 9000 — Routing & Auth
│   └── src/main/java/.../gateway/
│       ├── routes/Routes.java             # Route definitions + Circuit Breakers
│       └── config/SecurityConfig.java     # JWT + CORS config
│
├── product-service/                 # Port 8080 — MongoDB
│   └── src/main/java/.../product/
│       ├── model/Product.java
│       ├── repository/ProductRepository.java
│       ├── service/ProductService.java
│       └── controller/ProductController.java
│
├── order-service/                   # Port 8081 — MySQL + Kafka Producer
│   └── src/main/java/.../order/
│       ├── model/Order.java
│       ├── client/InventoryClient.java    # Declarative HTTP client
│       ├── event/OrderPlacedEvent.java    # Avro-generated
│       ├── service/OrderService.java
│       └── config/RestClientConfig.java
│
├── inventory-service/               # Port 8082 — MySQL
│   └── src/main/java/.../inventory/
│       ├── model/Inventory.java
│       ├── repository/InventoryRepository.java
│       └── service/InventoryService.java
│
├── notification-service/            # Port 8083 — Kafka Consumer + Email
│   └── src/main/java/.../notification/
│       └── service/NotificationService.java  # @KafkaListener
│
├── docker/
│   ├── mysql/init.sql               # Creates order_service + inventory_service DBs
│   ├── keycloak/realms/             # Keycloak realm auto-import
│   ├── prometheus/prometheus.yml    # Scrape configs for all services
│   ├── tempo/tempo.yml              # Tempo tracing config
│   └── grafana/                     # Grafana datasource + dashboard
│
└── k8s/
    ├── kind/                        # Kind cluster scripts
    └── manifests/
        ├── applications/            # Service deployments + ConfigMaps
        └── infra/                   # Infrastructure deployments
```

---

## 🔄 Complete Request Flow Example

**Placing an Order — End-to-End:**

```
1. Client sends:
   POST http://localhost:9000/api/order
   Authorization: Bearer <JWT>
   Body: { skuCode: "iphone_15", quantity: 1, userDetails: {...} }

2. API Gateway (:9000):
   → Validates JWT token against Keycloak (:8181)
   → Routes to Order Service (:8081) with Circuit Breaker

3. Order Service (:8081):
   → Calls Inventory Service (:8082):
      GET /api/inventory?skuCode=iphone_15&quantity=1
      [Resilience4J CB + Retry protecting this call]
   → Returns: true (100 units in stock)

4. Order Service (:8081):
   → Saves Order to MySQL (order_service.t_orders)
   → Publishes OrderPlacedEvent to Kafka topic "order-placed"
      [Avro serialized via Schema Registry (:8085)]

5. Notification Service (:8083):
   → Consumes event from Kafka
   → Sends email to user@example.com via Mailtrap SMTP

6. Response to Client: "Order Placed Successfully" (HTTP 201)
```

---

*Built with ❤️ using Spring Boot 3, Java 21, Apache Kafka, and the full Spring Cloud ecosystem.*

