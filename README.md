# Engine-Transactional

Motor de transferencias entre cuentas que no pierde ni duplica dinero, aunque lleguen muchas peticiones a la vez. Hecho con C# / .NET 10, PostgreSQL y RabbitMQ.

*A money-transfer engine with idempotent requests, pessimistic locking and a double-entry ledger, tested under concurrency against a real PostgreSQL.*

## El problema

Un cliente reintenta un cobro porque se cortó la red, o dos compras gastan el mismo saldo al mismo tiempo. Sin control de concurrencia, el resultado es un cobro doble o un saldo negativo.

## Cómo lo resuelve

1. `POST /v1/transactions` guarda la transferencia como pendiente y responde `202`. La llave `X-Idempotency-Key` es única en la base: un reintento recibe la transferencia original y no crea otra.
2. Cada transferencia nueva y cada resultado dejan un evento en la tabla `outbox`, dentro de la misma transacción. Un relevo los publica en RabbitMQ y los marca cuando el broker confirma. Si RabbitMQ se cae, los eventos esperan y nada se pierde.
3. Un consumidor lee la cola `tx.process`, liquida la transferencia del mensaje y solo entonces lo confirma. Si el mismo mensaje llega otra vez, ve que la transferencia ya no está pendiente y no hace nada. Si la base falla, reintenta después de 1 s, 5 s, 30 s, 2 min y 10 min; si aun así no puede, aparta el mensaje en `tx.dlq`.
4. Liquidar bloquea las dos cuentas siempre en el mismo orden, mueve el saldo y escribe un cargo y un abono en el libro mayor. Todo pasa en una sola transacción.

Sin RabbitMQ configurado, un worker liquida los pendientes directo desde PostgreSQL con `FOR UPDATE SKIP LOCKED`.

## Qué está comprobado

Las pruebas corren contra PostgreSQL y RabbitMQ reales:

- 400 transferencias cruzadas con 16 workers: el total no cambia, el libro mayor suma cero y no hay deadlocks.
- 50 cargos compiten por un saldo que alcanza para 10: pasan exactamente 10 y el saldo queda en cero.
- La misma llave enviada 20 veces a la vez crea una sola transferencia y un solo evento.
- 8 relevos a la vez publican 120 eventos sin repetir ni perder ninguno, y una falla a medio lote solo reenvía lo que faltaba.
- El mismo mensaje entregado 10 veces mueve el dinero una sola vez.
- Un consumidor que se cae después de liquidar y antes de confirmar no provoca un segundo cobro.
- Un mensaje que falla espera cada vez más, no detiene a los demás y termina en `tx.dlq` con el motivo. Uno que no se puede leer llega ahí sin reintentos.

Los objetivos de latencia y de transacciones por segundo del [PRD](docs/PRD.md) todavía no se han medido.

## Correrlo

```bash
docker compose up --build        # API en http://localhost:8080
```

Pruebas (necesitan PostgreSQL y RabbitMQ locales; `ENGINE_TEST_PG` y `ENGINE_TEST_RABBIT` cambian los servidores):

```bash
dotnet test
```

## Estructura

| Carpeta | Contenido |
| --- | --- |
| `src/Engine.Domain` | Dinero, cuentas y transferencias. Sin dependencias. |
| `src/Engine.Application` | Casos de uso y puertos. |
| `src/Engine.Infrastructure` | PostgreSQL con SQL directo (Npgsql) y RabbitMQ. |
| `src/Engine.Api` | API HTTP, consumidor de la cola, worker y relevo de eventos. |
| `tests/Engine.Tests` | Pruebas de dominio, concurrencia, eventos y API. |

## Límites actuales

- La entrega de eventos es de al menos una vez: un evento se puede repetir con el mismo `MessageId`.
- Sacar mensajes de `tx.dlq` es manual, desde la consola de RabbitMQ. Mientras tanto, su transferencia sigue pendiente.
- Los eventos publicados no se borran de `outbox`.

## Lo que sigue

- [ ] Redis como caché de respuestas idempotentes
- [ ] Trazas y métricas con OpenTelemetry
- [ ] Prueba de carga con resultados publicados

Diseño: [arquitectura](docs/ARCHITECTURE.md) · [requerimientos](docs/PRD.md) · [OpenAPI](docs/openapi.yaml)
