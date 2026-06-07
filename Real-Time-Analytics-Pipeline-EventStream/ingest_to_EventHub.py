import asyncio
import json
import logging
import os
import sys
import time
import traceback

from azure.eventhub.aio import EventHubProducerClient
from azure.eventhub import EventData


# ---------------------------------------------------------------
# CONFIGURATION
# ---------------------------------------------------------------

CONNECTION_STR = "Endpoint=sb://esehpn6f05h9buzzchpvbs.servicebus.windows.net/;SharedAccessKeyName=key_f765983d-545d-415a-b894-de7413354d8e;SharedAccessKey=f/Awaostufnk3PicJJuUphCgnwSnw3YQG+AEhGg1w/0=;EntityPath=esehpn6f05h9buzzchpvbs_eh"
RECIPES_FILE = r"c:\RTA_EventStream\US_recipes.json"

BATCH_SIZE = 5
DELAY_SECONDS = 0.1

# False = send each top-level JSON record as one raw event.
# True  = send the whole JSON file as one single raw event.
SEND_WHOLE_FILE_AS_ONE_EVENT = False


# ---------------------------------------------------------------
# LOGGING
# ---------------------------------------------------------------

try:
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8", errors="replace")
except Exception:
    pass

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s  %(levelname)-8s  %(message)s",
    datefmt="%H:%M:%S",
    stream=sys.stdout,
    force=True,
)

log = logging.getLogger(__name__)


# ---------------------------------------------------------------
# VALIDATION
# ---------------------------------------------------------------

def validate_config() -> None:
    if (
        not CONNECTION_STR
        or CONNECTION_STR == "PASTE_YOUR_CONNECTION_STRING_HERE"
        or "Endpoint=" not in CONNECTION_STR
    ):
        log.error("[ERROR] Invalid or empty connection string.")
        log.error("Paste your Fabric Eventstream connection string into CONNECTION_STR.")
        sys.exit(1)

    if not os.path.isfile(RECIPES_FILE):
        log.error("[ERROR] JSON file not found: %s", RECIPES_FILE)
        sys.exit(1)

    log.info("[OK] Config validated.")


# ---------------------------------------------------------------
# LOAD RAW JSON
# ---------------------------------------------------------------

def load_raw_json(filepath: str):
    try:
        with open(filepath, "r", encoding="utf-8") as f:
            raw_json = json.load(f)

        log.info("[OK] Loaded raw JSON file: %s", filepath)
        return raw_json

    except json.JSONDecodeError as e:
        log.error("[ERROR] Invalid JSON file.")
        log.error("JSON error: %s", e)
        sys.exit(1)

    except Exception as e:
        log.error("[ERROR] Could not read JSON file.")
        log.error("File error: %s", e)
        sys.exit(1)


# ---------------------------------------------------------------
# RAW RECORD HANDLING
# ---------------------------------------------------------------

def get_raw_events(raw_json):
    if SEND_WHOLE_FILE_AS_ONE_EVENT:
        return [raw_json]

    if isinstance(raw_json, list):
        return raw_json

    if isinstance(raw_json, dict):
        return list(raw_json.values())

    return [raw_json]


def chunked(items: list, size: int):
    for i in range(0, len(items), size):
        yield items[i:i + size]


# ---------------------------------------------------------------
# TEST CONNECTION
# ---------------------------------------------------------------

async def send_test_event() -> None:
    log.info("[..] Testing Eventstream connection ...")

    test_event = {
        "test": True,
        "message": "Raw ingestion connection test"
    }

    try:
        async with EventHubProducerClient.from_connection_string(
            conn_str=CONNECTION_STR
        ) as producer:
            batch = await producer.create_batch()
            batch.add(EventData(json.dumps(test_event)))
            await producer.send_batch(batch)

        log.info("[OK] Test event sent successfully.")

    except Exception as e:
        log.error("[ERROR] Connection test failed.")
        log.error("Error type: %s", type(e).__name__)
        log.error("Error message: %s", e)
        traceback.print_exc()
        sys.exit(1)


# ---------------------------------------------------------------
# SEND RAW JSON EVENTS
# ---------------------------------------------------------------

async def send_raw_events(raw_events: list) -> None:
    total_sent = 0
    total_events = len(raw_events)

    if total_events == 0:
        log.error("[ERROR] No records found in JSON file.")
        sys.exit(1)

    log.info("[..] Starting raw ingestion.")
    log.info("[..] Total raw events to send: %d", total_events)

    async with EventHubProducerClient.from_connection_string(
        conn_str=CONNECTION_STR
    ) as producer:

        total_batches = (total_events + BATCH_SIZE - 1) // BATCH_SIZE

        for batch_number, records in enumerate(
            chunked(raw_events, BATCH_SIZE),
            start=1
        ):
            event_batch = await producer.create_batch()
            batch_count = 0

            for record in records:
                raw_payload = json.dumps(record, ensure_ascii=False)

                try:
                    event_batch.add(EventData(raw_payload))
                    batch_count += 1

                except ValueError:
                    if batch_count > 0:
                        await producer.send_batch(event_batch)
                        total_sent += batch_count

                    event_batch = await producer.create_batch()
                    batch_count = 0

                    event_batch.add(EventData(raw_payload))
                    batch_count += 1

            if batch_count > 0:
                await producer.send_batch(event_batch)
                total_sent += batch_count

            percent = round((batch_number / total_batches) * 100)

            log.info(
                "[SEND] Batch %d/%d | Sent %d/%d raw events [%d%%]",
                batch_number,
                total_batches,
                total_sent,
                total_events,
                percent,
            )

            if batch_number < total_batches:
                await asyncio.sleep(DELAY_SECONDS)

    log.info("[DONE] Raw ingestion completed.")
    log.info("[DONE] Total raw events sent: %d/%d", total_sent, total_events)
    log.info("Verify in Fabric Eventstream Data preview.")


# ---------------------------------------------------------------
# MAIN
# ---------------------------------------------------------------

async def main() -> None:
    print("=" * 60)
    print("  RAW JSON -> Fabric Eventstream")
    print("=" * 60)

    validate_config()

    raw_json = load_raw_json(RECIPES_FILE)
    raw_events = get_raw_events(raw_json)

    log.info("[OK] Raw mode enabled. No transformations will be applied.")
    log.info("[OK] Records are sent as raw JSON payloads.")

    await send_test_event()

    await asyncio.sleep(2)

    start = time.perf_counter()

    await send_raw_events(raw_events)

    elapsed = time.perf_counter() - start
    log.info("[DONE] Total time: %.1f seconds", elapsed)


if __name__ == "__main__":
    try:
        asyncio.run(main())

    except KeyboardInterrupt:
        log.warning("[STOPPED] Script interrupted by user.")
        sys.exit(1)

    except Exception as e:
        log.error("[FATAL] Script failed.")
        log.error("Error type: %s", type(e).__name__)
        log.error("Error message: %s", e)
        traceback.print_exc()
        sys.exit(1)
