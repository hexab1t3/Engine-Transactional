# Engine-Transactional

Motor de transferencias entre cuentas que no pierde ni duplica dinero, aunque lleguen muchas peticiones a la vez. Hecho con C# / .NET 10 y PostgreSQL.

*A money-transfer engine with idempotent requests, pessimistic locking and a double-entry ledger, tested under concurrency against a real PostgreSQL.*

## El problema

Un cliente reintenta un cobro porque se cortó la red, o dos compras gastan el mismo saldo al mismo tiempo. Sin control de concurrencia, el resultado es un cobro doble o un saldo negativo.

## Cómo lo resuelve

1. `POST /v1/transactions` guarda la transferencia como pendiente y responde `202`. La llave `X-Idempotency-Key` es única en la base: un reintento recibe la transferencia original y no crea otra.
2. Un worker toma pendientes con `FOR UPDATE SKIP LOCKED`, así varios workers trabajan sin repetirse.
3. Bloquea las dos cuentas siempre en el mismo orden, mueve el saldo y escribe un cargo y un abono en el libro mayor. Todo pasa en una sola transacción.

## Qué está comprobado

Las pruebas corren contra un PostgreSQL real, no contra un simulacro:

- 400 transferencias cruzadas con 16 workers: el total no cambia, el libro mayor suma cero y no hay deadlocks.
- 50 cargos compiten por un saldo que alcanza para 10: pasan exactamente 10 y el saldo queda en cero.
- La misma llave enviada 20 veces a la vez crea una sola transferencia.

Los objetivos de latencia y de transacciones por segundo del [PRD](docs/PRD.md) todavía no se han medido.

## Correrlo

```bash
docker compose up --build        # API en http://localhost:8080
```

Pruebas (necesitan un PostgreSQL local; `ENGINE_TEST_PG` cambia el servidor):

```bash
dotnet test
```

## Estructura

| Carpeta | Contenido |
| --- | --- |
| `src/Engine.Domain` | Dinero, cuentas y transferencias. Sin dependencias. |
| `src/Engine.Application` | Casos de uso y puertos. |
| `src/Engine.Infrastructure` | PostgreSQL con SQL directo (Npgsql). |
| `src/Engine.Api` | API HTTP y worker. |
| `tests/Engine.Tests` | Pruebas de dominio, concurrencia y API. |

## Lo que sigue

- [ ] Publicar eventos a RabbitMQ con patrón outbox
- [ ] Reintentos con espera exponencial y cola de mensajes muertos
- [ ] Redis como caché de respuestas idempotentes
- [ ] Trazas y métricas con OpenTelemetry
- [ ] Prueba de carga con resultados publicados

Diseño: [arquitectura](docs/ARCHITECTURE.md) · [requerimientos](docs/PRD.md) · [OpenAPI](docs/openapi.yaml)
