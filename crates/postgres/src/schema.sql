-- Messages that wait to be sent. A row is deleted when the broker has the message.
CREATE TABLE packhorse.outbox (
    seq          bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    -- One relay at a time owns a lane. Messages with a key are in lanes 0 to 63, the same key
    -- always in the same lane. Messages without a key are in lanes 64 to 95, and in lanes 96 to
    -- 103 after a failure, so that they are not in the way of others while they wait.
    lane         smallint NOT NULL,
    id           uuid NOT NULL,
    destination  text NOT NULL,
    key          text,
    content_type text NOT NULL,
    body         bytea NOT NULL,
    created_at   timestamptz NOT NULL DEFAULT now(),
    failures     integer NOT NULL DEFAULT 0,
    -- Only set after a failure.
    due_at       timestamptz,
    error        text
);
CREATE INDEX outbox_lane ON packhorse.outbox (lane, seq);
CREATE INDEX outbox_failed ON packhorse.outbox (key, seq) WHERE due_at IS NOT NULL;

CREATE TABLE packhorse.lane (
    lane      smallint PRIMARY KEY,
    claim     uuid,
    until     timestamptz,
    served_at timestamptz NOT NULL DEFAULT now()
) WITH (fillfactor = 50);
INSERT INTO packhorse.lane (lane) SELECT generate_series(0, 103);

-- Messages that the broker refused too often. Nothing deletes them.
CREATE TABLE packhorse.dead (
    seq          bigint PRIMARY KEY,
    id           uuid NOT NULL,
    destination  text NOT NULL,
    key          text,
    content_type text NOT NULL,
    body         bytea NOT NULL,
    created_at   timestamptz NOT NULL,
    died_at      timestamptz NOT NULL DEFAULT now(),
    failures     integer NOT NULL,
    error        text NOT NULL
);

-- Messages that were handled, to recognise copies.
CREATE TABLE packhorse.inbox (
    endpoint   text NOT NULL,
    id         uuid NOT NULL,
    handled_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (endpoint, id)
);
CREATE INDEX inbox_handled_at ON packhorse.inbox (handled_at);

-- Stores a message in the outbox. A function, so that every language and every database library
-- can do it with one call.
CREATE FUNCTION packhorse.send(
    id uuid, destination text, key text, content_type text, body bytea
) RETURNS void LANGUAGE plpgsql AS $$
BEGIN
    IF key IS NOT NULL THEN
        -- The number of a row is given at the insert, but others see it at the commit. Without
        -- this lock a later number could be seen, and sent, before an earlier one.
        PERFORM pg_advisory_xact_lock(hashtextextended(key, 7017280452245743464));
    END IF;
    INSERT INTO packhorse.outbox (lane, id, destination, key, content_type, body) VALUES (
        CASE WHEN key IS NULL THEN 64 + floor(random() * 32)
             ELSE hashtextextended(key, 0) & 63 END,
        id, destination, key, content_type, body
    );
    -- Arrives with the commit, and only once per transaction.
    PERFORM pg_notify('packhorse_outbox', '');
END
$$;
