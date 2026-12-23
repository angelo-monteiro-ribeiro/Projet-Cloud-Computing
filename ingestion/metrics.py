import os
import psycopg2


def get_db_connection():
    return psycopg2.connect(
        host=os.getenv("POSTGRES_HOST", "postgres"),
        port=int(os.getenv("POSTGRES_PORT", "5432")),
        dbname=os.getenv("POSTGRES_DB", "lakehouse"),
        user=os.getenv("POSTGRES_USER", "lakehouse"),
        password=os.getenv("POSTGRES_PASSWORD", "lakehouse"),
    )


def update_worker_status(
    worker_id: str,
    worker_type: str,
    status: str,
    departments: str = "",
    records_fetched: int = 0,
    messages_published: int = 0,
    messages_consumed: int = 0,
    records_stored_raw: int = 0,
    errors_count: int = 0,
):
    sql = """
        INSERT INTO worker_status (
            worker_id, worker_type, status, departments,
            records_fetched, messages_published, messages_consumed,
            records_stored_raw, errors_count, last_heartbeat, updated_at
        )
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, NOW(), NOW())
        ON CONFLICT (worker_id) DO UPDATE SET
            status = EXCLUDED.status,
            departments = EXCLUDED.departments,
            records_fetched = EXCLUDED.records_fetched,
            messages_published = EXCLUDED.messages_published,
            messages_consumed = EXCLUDED.messages_consumed,
            records_stored_raw = EXCLUDED.records_stored_raw,
            errors_count = EXCLUDED.errors_count,
            last_heartbeat = NOW(),
            updated_at = NOW();
    """
    try:
        with get_db_connection() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    sql,
                    (
                        worker_id, worker_type, status, departments,
                        records_fetched, messages_published, messages_consumed,
                        records_stored_raw, errors_count,
                    ),
                )
    except Exception as exc:
        print(f"[METRICS WARNING] Impossible de mettre a jour worker_status: {exc}")


def record_throughput(worker_id: str, worker_type: str, records_delta: int, duration_sec: float):
    if records_delta <= 0 or duration_sec <= 0:
        return
    rate = records_delta / duration_sec
    sql = """
        INSERT INTO throughput_samples (worker_id, worker_type, records_delta, duration_sec, rate_per_sec)
        VALUES (%s, %s, %s, %s, %s);
    """
    try:
        with get_db_connection() as conn:
            with conn.cursor() as cur:
                cur.execute(sql, (worker_id, worker_type, records_delta, duration_sec, rate))
    except Exception as exc:
        print(f"[METRICS WARNING] Impossible d'enregistrer le debit: {exc}")