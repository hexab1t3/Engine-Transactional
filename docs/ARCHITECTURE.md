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
| Worker con bloqueo pesimista y libro mayor | Hecho; recibe el trabajo de RabbitMQ, o de PostgreSQL con `FOR UPDATE SKIP LOCKED` si no hay broker |
| Publicación a RabbitMQ con buzón de salida (outbox) | Hecha |
| Consumidor de RabbitMQ que tolera mensajes repetidos | Hecho |
| Reintentos con espera creciente y DLQ | Hecho |

## 3. Decisiones

- **Orden de bloqueo por id.** Dos transferencias cruzadas (A→B y B→A) piden los candados en el mismo orden, así que no se traban entre sí.
- **La base de datos decide la idempotencia.** Si dos reintentos llegan al mismo tiempo, la restricción `UNIQUE` deja pasar uno y el otro recibe la transferencia original.
- **Partida doble.** Cada transferencia completada escribe un cargo y un abono. El saldo de una cuenta se puede reconstruir y auditar desde `ledger_entries`.
- **Buzón de salida.** Guardar en PostgreSQL y publicar en RabbitMQ son dos sistemas: si el proceso muere entre los dos, se pierde un aviso o se anuncia algo que no pasó. Por eso el evento se guarda en la tabla `outbox` dentro de la misma transacción, y un relevo lo publica después y espera la confirmación del broker.
- **Entrega al menos una vez.** Si el proceso muere justo después de la confirmación, el evento se publica otra vez con el mismo `MessageId`. Quien lo recibe debe ignorar los repetidos.
- **El estado de la transferencia detecta los repetidos.** No hay tabla de mensajes vistos: el consumidor busca la transferencia pendiente con `FOR UPDATE` y, si otro mensaje igual la está liquidando, espera y luego ya no la encuentra pendiente. También cubre dos mensajes con `MessageId` distinto para la misma transferencia.
- **Confirmar al final.** El mensaje se confirma después del `COMMIT`. Si el proceso muere en medio, RabbitMQ lo entrega otra vez y no pasa nada; confirmar antes podría dejar una transferencia sin liquidar.
- **Reintentos con colas de espera.** Cada espera tiene su cola con TTL, que al vencer regresa el mensaje a `tx.process`. El consumidor no se queda dormido con mensajes en la mano, y las esperas sobreviven a un reinicio. No se usa un TTL por mensaje porque RabbitMQ solo vence el mensaje del frente: uno de 10 minutos detendría a uno de 1 segundo.
- **Apartar en vez de borrar.** Lo que no se pudo liquidar queda en `tx.dlq` con su motivo (`x-dead-reason`) y su número de intentos (`x-attempt`).
