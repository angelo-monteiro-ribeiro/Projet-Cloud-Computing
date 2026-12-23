import json
import os
import signal
import time
import requests
from kafka import KafkaProducer
from ingestion.metrics import record_throughput, update_worker_status

# --- Configuration depuis les variables d'environnement ---
WORKER_ID = os.getenv("WORKER_ID", "producer-1")
DEPARTMENTS = [d.strip() for d in os.getenv("DEPARTMENTS", "69,01").split(",") if d.strip()]
API_URL = os.getenv("ADEME_API_URL", "https://data.ademe.fr/data-fair/api/v1/datasets/dpe03existant/lines")
PAGE_SIZE = int(os.getenv("ADEME_PAGE_SIZE", "500"))
MAX_RECORDS_PER_DEPT = int(os.getenv("MAX_RECORDS_PER_DEPT", "2000"))
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC_RAW", "dpe-raw")


running = True


def handle_shutdown(signum, frame):
    global running
    print(f"[{WORKER_ID}] Signal d'arret recu ({signum}), fin propre en cours...")
    running = False


signal.signal(signal.SIGINT, handle_shutdown)
signal.signal(signal.SIGTERM, handle_shutdown)


def fetch_page_with_retry(session: requests.Session, url: str, params: dict | None = None, max_retries: int = 3) -> dict:
    for attempt in range(1, max_retries + 1):
        try:
            resp = session.get(url, params=params, timeout=30)
            resp.raise_for_status()
            return resp.json()
        except requests.RequestException as exc:
            if attempt == max_retries:
                raise
            wait_sec = 2 ** attempt
            print(f"[{WORKER_ID}] Erreur API (tentative {attempt}/{max_retries}): {exc}. Pause {wait_sec}s...")
            time.sleep(wait_sec)


def create_kafka_producer() -> KafkaProducer:
    return KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP.split(","),
        key_serializer=lambda k: k.encode("utf-8") if k else None,
        value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"),
        acks="all",       
        retries=5,       
        linger_ms=50,     
        batch_size=65536, 
    )


def main():
    dept_str = ",".join(DEPARTMENTS)
    print(f"[{WORKER_ID}] Demarrage — departements={dept_str}, max/dept={MAX_RECORDS_PER_DEPT}")

    producer = create_kafka_producer()
    session = requests.Session()

    total_fetched = 0
    total_published = 0
    total_errors = 0

    update_worker_status(WORKER_ID, "producer", "running", dept_str)

    try:
        for dept in DEPARTMENTS:
            if not running:
                break

            dept_count = 0
            next_url = API_URL
            params = {"size": PAGE_SIZE, "code_departement_ban_eq": dept}
            print(f"[{WORKER_ID}] Collecte du departement {dept}...")

            while running and next_url:
                if MAX_RECORDS_PER_DEPT > 0 and dept_count >= MAX_RECORDS_PER_DEPT:
                    break

                batch_start = time.time()
                try:
                    payload = fetch_page_with_retry(session, next_url, params=params)
                except Exception as exc:
                    total_errors += 1
                    print(f"[{WORKER_ID}] Echec definitif sur dept {dept}: {exc}")
                    update_worker_status(
                        WORKER_ID, "producer", "error", dept_str,
                        total_fetched, total_published, errors_count=total_errors,
                    )
                    break

                params = None
                results = payload.get("results", [])
                if not results:
                    break

                if MAX_RECORDS_PER_DEPT > 0:
                    remaining = MAX_RECORDS_PER_DEPT - dept_count
                    results = results[:remaining]

                total_fetched += len(results)
                published_in_batch = 0

                for record in results:
                    key = str(record.get("numero_dpe") or f"{dept}-{dept_count}")
                    try:
                        producer.send(KAFKA_TOPIC, key=key, value=record)
                        published_in_batch += 1
                        total_published += 1
                        dept_count += 1
                    except Exception as exc:
                        total_errors += 1
                        print(f"[{WORKER_ID}] Erreur publication Kafka: {exc}")

                producer.flush()
                duration = time.time() - batch_start

                record_throughput(WORKER_ID, "producer", published_in_batch, duration)
                update_worker_status(
                    WORKER_ID, "producer", "running", dept_str,
                    total_fetched, total_published, errors_count=total_errors,
                )
                print(
                    f"[{WORKER_ID}] dept={dept} | lot={published_in_batch} | "
                    f"total_dept={dept_count} | debit={published_in_batch / max(duration, 0.01):.1f} lignes/s"
                )

                next_url = payload.get("next")

        final_status = "completed" if running else "stopped"
        update_worker_status(
            WORKER_ID, "producer", final_status, dept_str,
            total_fetched, total_published, errors_count=total_errors,
        )
        print(f"[{WORKER_ID}] Termine ({final_status}) — {total_published} messages publies, {total_errors} erreurs.")
    finally:
        producer.flush()
        producer.close()
        session.close()


if __name__ == "__main__":
    main()