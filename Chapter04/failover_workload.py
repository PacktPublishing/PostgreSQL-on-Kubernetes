#!/usr/bin/env python3
import logging
import os
import random
import socket
import time

import psycopg

INITIAL_INTERVAL      = 0.5    # seconds
MAX_INTERVAL          = 30.0   # seconds
MAX_ELAPSED           = 120.0  # seconds
BATCH_SIZE            = 100
BATCH_COUNT           = 10
SLEEP_BETWEEN_BATCHES = 0.1    # seconds
SLEEP_AFTER_TX        = 1.0    # seconds

RETRYABLE_SQLSTATES = {"57P01", "57P02", "57P03"}


def is_retryable(exc):
    if isinstance(exc, psycopg.Error) and exc.sqlstate:
        return exc.sqlstate.startswith("08") or exc.sqlstate in RETRYABLE_SQLSTATES
    return isinstance(exc, (psycopg.OperationalError, OSError))


def connect_with_retry(dsn):
    interval, started, retries = INITIAL_INTERVAL, time.monotonic(), 0
    while True:
        try:
            return psycopg.connect(dsn, autocommit=True), retries
        except Exception:
            if time.monotonic() - started + interval > MAX_ELAPSED:
                raise
            time.sleep(interval)
            interval = min(interval * 2, MAX_INTERVAL)
            retries += 1


def create_table(dsn):
    conn, _ = connect_with_retry(dsn)
    with conn, conn.transaction():
        # CREATE TABLE IF NOT EXISTS can fail when replicas run it concurrently
        conn.execute("SELECT pg_advisory_xact_lock(hashtext('heartbeat'))")
        conn.execute("""
            CREATE TABLE IF NOT EXISTS heartbeat (
                n      bigserial PRIMARY KEY,
                t      text NOT NULL,
                source text NOT NULL
            )
        """)


def run_transaction(conn, source):
    with conn.transaction():
        conn.execute("DELETE FROM heartbeat WHERE source = %s", [source])
        for i in range(BATCH_COUNT):
            offset = i * BATCH_SIZE
            conn.execute("""
                INSERT INTO heartbeat (t, source)
                SELECT md5(s::text), %s
                FROM generate_series(%s::int, %s::int) AS s
            """, [source, offset + 1, offset + BATCH_SIZE])
            time.sleep(SLEEP_BETWEEN_BATCHES)


def run_iteration(dsn, source):
    conn, conn_retries = connect_with_retry(dsn)
    interval, started, tx_retries = INITIAL_INTERVAL, time.monotonic(), 0
    try:
        while True:
            try:
                run_transaction(conn, source)
                break
            except Exception as exc:
                if not is_retryable(exc):
                    logging.error("unexpected error: %s", exc)
                    return
                logging.error("retriable error: %s", exc)
                if time.monotonic() - started + interval > MAX_ELAPSED:
                    logging.warning("gave up: could not complete transaction within 2 minutes")
                    return
                conn.close()
                time.sleep(interval)
                interval = min(interval * 2, MAX_INTERVAL)
                tx_retries += 1
                try:
                    conn, _ = connect_with_retry(dsn)
                except Exception:
                    logging.warning("gave up: could not reconnect within 2 minutes")
                    return
        if tx_retries > 0:
            logging.info("transaction retried %d time(s) after in-flight failure, committed", tx_retries)
        elif conn_retries > 0:
            logging.info("reconnected after %d attempt(s), committed", conn_retries)
        else:
            logging.info("committed")
    finally:
        conn.close()
    time.sleep(SLEEP_AFTER_TX)


def main():
    logging.basicConfig(
        format="%(asctime)s %(levelname)s %(message)s",
        datefmt="%Y-%m-%dT%H:%M:%SZ",
        level=logging.INFO,
    )
    source = socket.gethostname()
    dsn = os.environ.get("DATABASE_URL", "")
    if not dsn:
        raise SystemExit("DATABASE_URL is not set")
    create_table(dsn)
    time.sleep(random.uniform(0, 4))
    while True:
        run_iteration(dsn, source)


if __name__ == "__main__":
    main()
