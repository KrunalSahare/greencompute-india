"""Consume energy-readings in a consumer group, detect spikes, and write alerts; offsets are committed
only AFTER a batch is processed and persisted (at-least-once delivery; restart resumes from the last commit).

    python -m ingestion.kafka.consumer --group greencompute-energy --max-messages 5000
Run two copies with the same --group to see the topic's partitions split between consumers.
"""
from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

from common import config
from common.logging_setup import configure_logging, get_logger
from .messages import TOPIC_ENERGY, StreamingProcessor, decode

log = get_logger("kafka.consumer")


def main(argv=None) -> int:
    configure_logging()
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--bootstrap", default=config.KAFKA_BOOTSTRAP)
    ap.add_argument("--topic", default=TOPIC_ENERGY)
    ap.add_argument("--group", default="greencompute-energy")
    ap.add_argument("--max-messages", type=int, default=0, help="stop after N messages (0 = run until idle timeout)")
    ap.add_argument("--idle-seconds", type=int, default=10)
    ap.add_argument("--out", default=str(config.DATA_DIR / "streaming" / "alerts.jsonl"))
    a = ap.parse_args(argv)

    from kafka import KafkaConsumer  # type: ignore

    consumer = KafkaConsumer(a.topic, bootstrap_servers=a.bootstrap, group_id=a.group, enable_auto_commit=False,
                             auto_offset_reset="earliest", value_deserializer=decode,
                             consumer_timeout_ms=a.idle_seconds * 1000, max_poll_records=500)
    proc, out = StreamingProcessor(), Path(a.out)
    out.parent.mkdir(parents=True, exist_ok=True)
    try:
        with open(out, "a", encoding="utf-8") as fh:
            while True:
                batch = consumer.poll(timeout_ms=1000)
                if not batch:
                    if a.idle_seconds and not consumer.assignment():
                        continue
                    break
                for tp, records in batch.items():
                    for rec in records:
                        for alert in proc.process(rec.value):
                            alert.update(partition=tp.partition, offset=rec.offset)
                            fh.write(json.dumps(alert) + "\n")
                    log.info("partition %d up to offset %d", tp.partition, records[-1].offset)
                fh.flush()
                consumer.commit()  # commit only after the batch was processed and persisted
                if a.max_messages and proc.processed >= a.max_messages:
                    break
    finally:
        consumer.close()
    log.info("processed %d messages; facilities seen: %d", proc.processed, len(proc.totals))
    return 0


if __name__ == "__main__":
    sys.exit(main())
