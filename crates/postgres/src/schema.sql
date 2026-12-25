-- Which version of this file made the schema.
CREATE TABLE packhorse.version (version integer NOT NULL);
INSERT INTO packhorse.version VALUES (1);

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

-- The functions below are for the relay. PostgreSQL keeps the plan of a statement, and most of the
-- time it makes that plan while the outbox is empty. Reading the whole table is the best plan then,
-- and a bad one when many messages have piled up. That is why the settings of the functions leave
-- only the plans that use the indexes.
--
-- Before version 18, PostgreSQL adds a huge cost to a plan with something that is switched off, and
-- some of it cannot be avoided, like the sorting in the first function. It then takes the statement
-- for an expensive one and compiles it to machine code, each time, which takes 300 ms instead of
-- less than one. So this is switched off, too.

-- Gives lanes with messages that are due to a relay, for as long as the lease, and returns the
-- first messages of these lanes.
CREATE FUNCTION packhorse.claim(
    new_claim uuid, max_messages bigint, max_lanes bigint, lease_ms bigint
) RETURNS SETOF packhorse.outbox LANGUAGE plpgsql
SET enable_seqscan = off SET enable_bitmapscan = off SET enable_sort = off
SET enable_hashjoin = off SET enable_mergejoin = off SET jit = off
AS $$
BEGIN
    FOR attempt IN 1..5 LOOP
        -- A message is due if it did not fail, or if its pause is over, and if no earlier one with
        -- the same key is in a pause. The LIMIT inside keeps the search short when a lane has a
        -- long row of messages behind one in a pause.
        WITH free AS MATERIALIZED (
            SELECT l.lane FROM packhorse.lane l
            WHERE (l.until IS NULL OR l.until <= now()) AND (
                SELECT true
                FROM (SELECT * FROM packhorse.outbox WHERE lane = l.lane ORDER BY seq LIMIT 10000) o
                WHERE (o.due_at IS NULL OR o.due_at <= now()) AND NOT EXISTS (
                    SELECT 1 FROM packhorse.outbox e
                    WHERE e.key = o.key AND e.seq < o.seq AND e.due_at > now())
                LIMIT 1)
            ORDER BY l.served_at
            LIMIT max_lanes
            FOR UPDATE SKIP LOCKED
        )
        UPDATE packhorse.lane l
        SET claim = new_claim, until = now() + lease_ms * interval '1 millisecond', served_at = now()
        FROM free WHERE l.lane = free.lane;
        EXIT WHEN NOT FOUND;

        -- This has to be a statement of its own, because it has to see what was sent until the
        -- lanes became ours. The statement above sees the outbox as it was when it started, and
        -- since then another relay may have sent messages and given their lanes back.
        RETURN QUERY
            SELECT m.*
            FROM packhorse.lane l CROSS JOIN LATERAL (
                SELECT o.*
                FROM (SELECT * FROM packhorse.outbox WHERE lane = l.lane ORDER BY seq LIMIT 10000) o
                WHERE (o.due_at IS NULL OR o.due_at <= now()) AND NOT EXISTS (
                    SELECT 1 FROM packhorse.outbox e
                    WHERE e.key = o.key AND e.seq < o.seq AND e.due_at > now())
                ORDER BY o.seq
                LIMIT max_messages
            ) m
            WHERE l.claim = new_claim
            -- The same share for each lane.
            ORDER BY row_number() OVER (PARTITION BY m.lane ORDER BY m.seq), m.seq
            LIMIT max_messages;
        EXIT WHEN FOUND;

        -- Another relay has sent them all.
        UPDATE packhorse.lane SET claim = NULL, until = NULL WHERE claim = new_claim;
    END LOOP;
END
$$;

-- Notes what happened to messages and gives the lanes back. A relay whose lease is over can only
-- say that messages were sent.
CREATE FUNCTION packhorse.settle(
    old_claim uuid, sent bigint[],
    failed bigint[], pauses_ms bigint[], errors text[],
    died bigint[], reasons text[]
) RETURNS void LANGUAGE plpgsql
SET enable_seqscan = off SET enable_bitmapscan = off SET enable_sort = off
SET enable_hashjoin = off SET enable_mergejoin = off SET jit = off
AS $$
BEGIN
    DELETE FROM packhorse.outbox WHERE seq = ANY(sent);

    PERFORM 1 FROM packhorse.lane WHERE claim = old_claim FOR UPDATE;
    IF NOT FOUND THEN
        RETURN;
    END IF;
    IF cardinality(failed) > 0 THEN
        UPDATE packhorse.outbox o
        SET lane = CASE WHEN o.key IS NULL THEN 96 + (o.lane & 7) ELSE o.lane END,
            failures = o.failures + 1,
            due_at = now() + f.pause_ms * interval '1 millisecond',
            error = f.error
        FROM unnest(failed, pauses_ms, errors) AS f (seq, pause_ms, error)
        WHERE o.seq = f.seq
          AND o.lane IN (SELECT l.lane FROM packhorse.lane l WHERE l.claim = old_claim);
    END IF;
    IF cardinality(died) > 0 THEN
        WITH gone AS (
            DELETE FROM packhorse.outbox o
            USING unnest(died, reasons) AS d (seq, reason)
            WHERE o.seq = d.seq
              AND o.lane IN (SELECT l.lane FROM packhorse.lane l WHERE l.claim = old_claim)
            RETURNING o.*, d.reason
        )
        INSERT INTO packhorse.dead
            (seq, id, destination, key, content_type, body, created_at, failures, error)
        SELECT g.seq, g.id, g.destination, g.key, g.content_type, g.body, g.created_at,
            g.failures + 1, g.reason
        FROM gone g;
    END IF;
    UPDATE packhorse.lane SET claim = NULL, until = NULL WHERE claim = old_claim;
END
$$;
