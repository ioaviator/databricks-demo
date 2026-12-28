# Databricks notebook source
import datetime
import json
import os
import random
import time
import uuid

VOLUME_PATH = "/Volumes/workspace/retail_pulse/landing/"
BATCH_SIZE = 10          # records per JSON file
INTERVAL_SECONDS = 2     # pause between files
MAX_BATCHES = 30         # set to None to run continuously

os.makedirs(VOLUME_PATH, exist_ok=True)


def make_event() -> dict:
    return {
        "id": str(uuid.uuid4()),
        "timestamp": datetime.datetime.now(datetime.timezone.utc).isoformat(),
        "value": random.randint(0, 100),
    }


def write_batch(target_dir: str, batch_size: int) -> str:
    ts = datetime.datetime.now(datetime.timezone.utc).strftime("%Y%m%dT%H%M%S%fZ")
    filename = f"events_{ts}_{uuid.uuid4().hex[:8]}.json"
    final_path = os.path.join(target_dir, filename)

    payload = "\n".join(json.dumps(make_event()) for _ in range(batch_size)) + "\n"
    with open(final_path, "w", encoding="utf-8") as f:
        f.write(payload)

    return final_path


batch_count = 0
while MAX_BATCHES is None or batch_count < MAX_BATCHES:
    path = write_batch(VOLUME_PATH, BATCH_SIZE)
    batch_count += 1
    print(f"[{batch_count}] Wrote {BATCH_SIZE} records -> {path}")
    time.sleep(INTERVAL_SECONDS)

