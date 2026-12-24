CREATE TABLE IF NOT EXISTS accounts (
    id        uuid PRIMARY KEY,
    currency  char(3) NOT NULL,
    balance   numeric(18, 2) NOT NULL CHECK (balance >= 0)
);

CREATE TABLE IF NOT EXISTS transfers (
    id                      uuid PRIMARY KEY,
    idempotency_key         uuid NOT NULL UNIQUE,
    request_hash            char(64) NOT NULL,
    source_account_id       uuid NOT NULL,
    destination_account_id  uuid NOT NULL,
    amount                  numeric(18, 2) NOT NULL CHECK (amount > 0),
    currency                char(3) NOT NULL,
    status                  text NOT NULL CHECK (status IN ('Pending', 'Completed', 'Failed')),
    failure_reason          text,
    created_at              timestamptz NOT NULL,
    updated_at              timestamptz NOT NULL
);

-- El worker solo busca pendientes; el índice parcial se queda chico aunque la tabla crezca.
CREATE INDEX IF NOT EXISTS ix_transfers_pending ON transfers (created_at) WHERE status = 'Pending';

-- Libro mayor de partida doble: cada transferencia completada deja un cargo y un abono que suman cero.
CREATE TABLE IF NOT EXISTS ledger_entries (
    id           bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    transfer_id  uuid NOT NULL REFERENCES transfers (id),
    account_id   uuid NOT NULL REFERENCES accounts (id),
    amount       numeric(18, 2) NOT NULL,
    created_at   timestamptz NOT NULL,
    UNIQUE (transfer_id, account_id)
);

-- Buzón de salida: el evento se guarda en la misma transacción que el cambio que anuncia.
-- Si RabbitMQ está caído, el evento espera aquí y no se pierde.
CREATE TABLE IF NOT EXISTS outbox (
    id            bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    event_id      uuid NOT NULL UNIQUE,
    type          text NOT NULL,
    payload       jsonb NOT NULL,
    occurred_at   timestamptz NOT NULL,
    published_at  timestamptz
);

CREATE INDEX IF NOT EXISTS ix_outbox_unpublished ON outbox (id) WHERE published_at IS NULL;
