# Plan de Engine-Transactional

Motor de transferencias que no duplica ni pierde dinero.

Un avance a la vez: código, pruebas y README al día. Se marca solo cuando está en la rama principal con las pruebas en verde.

- [x] 1. Transferencias idempotentes, bloqueo pesimista, libro mayor, API y pruebas de concurrencia
- [x] 2. Tabla outbox y publicación a RabbitMQ
- [x] 3. Consumidor de RabbitMQ con prueba de mensaje repetido
- [x] 4. Reintentos con espera exponencial y cola de mensajes muertos
- [ ] 5. Redis como caché de respuestas idempotentes
- [ ] 6. Reversos de transferencia con su asiento contable
- [ ] 7. Autenticación por cliente y límite de peticiones
- [ ] 8. Trazas y métricas con OpenTelemetry
- [ ] 9. Prueba de carga con resultados reales publicados
- [ ] 10. Despliegue de demostración y guía de operación

## Notas para continuar

- Avance 5: Redis entra solo como caché de la respuesta a una llave repetida; PostgreSQL sigue decidiendo. Si Redis no responde, la API debe seguir funcionando.
- Cambiar `RetryDelays` crea colas nuevas (la espera va en el nombre); las anteriores se vacían solas, pero hay que borrarlas a mano.
- Las pruebas necesitan PostgreSQL (`ENGINE_TEST_PG`) y RabbitMQ (`ENGINE_TEST_RABBIT`).
