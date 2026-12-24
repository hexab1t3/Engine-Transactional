# Especificación de Arquitectura de Sistemas

| Metadata | Detalle |
| :--- | :--- |
| **Proyecto:** | Core Transactional & Settlement Engine |
| **Estado:** | Diseño objetivo |
| **Autor:** | Cloud-Native Product Engineer |
| **Versión:** | `1.0.0` |

---

## 1. Visión General de la Arquitectura

El sistema utiliza el patrón **Event-Driven Architecture (EDA)** desacoplado con **Clean Architecture** en el backend. Está diseñado para separar la recepción de peticiones de alta velocidad (I/O Bound) del procesamiento y liquidación atómica en la base de datos (CPU/Storage Bound).

```mermaid
graph TD
    Client[Cliente / App / Frontend] -->|1. POST /v1/transactions| API[API Ingestion Engine - Go/C#]
    API -->|2. Validar / Reservar Llave| Redis[(Redis Cache & Locks)]
    API -->|3. Publicar Evento Transaccional| RabbitMQ{RabbitMQ Exchange}
    RabbitMQ -->|4. Cola de Trabajo: tx.process| Worker[Worker Engine]
    RabbitMQ -->|5. Fallos Persistentes| DLQ[Dead Letter Queue: tx.dlq]
    Worker -->|6. Transacción ACID + Pessimistic Lock| Postgres[(PostgreSQL Core DB)]
```

## 2. Qué parte ya existe

| Pieza | Estado |
| :--- | :--- |
| API de ingesta y consulta | Hecha |
| Idempotencia | Hecha en PostgreSQL con restricción `UNIQUE`; Redis entrará como caché, no como fuente de verdad |
| Worker con bloqueo pesimista y libro mayor | Hecho; hoy toma los pendientes con `FOR UPDATE SKIP LOCKED` |
| RabbitMQ, reintentos y DLQ | Pendiente |

## 3. Decisiones

- **Orden de bloqueo por id.** Dos transferencias cruzadas (A→B y B→A) piden los candados en el mismo orden, así que no se traban entre sí.
- **La base de datos decide la idempotencia.** Si dos reintentos llegan al mismo tiempo, la restricción `UNIQUE` deja pasar uno y el otro recibe la transferencia original.
- **Partida doble.** Cada transferencia completada escribe un cargo y un abono. El saldo de una cuenta se puede reconstruir y auditar desde `ledger_entries`.
