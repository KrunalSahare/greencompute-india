"""Create the GreenCompute topics (idempotent). Requires: pip install -r requirements-kafka.txt"""
from __future__ import annotations

import argparse
import sys

from common import config
from common.logging_setup import configure_logging, get_logger
from .messages import DEFAULT_PARTITIONS, TOPICS

log = get_logger("kafka.topics")


def create_topics(bootstrap: str, partitions: int = DEFAULT_PARTITIONS, replication: int = 1) -> list[str]:
    from kafka.admin import KafkaAdminClient, NewTopic  # type: ignore
    from kafka.errors import TopicAlreadyExistsError  # type: ignore

    admin = KafkaAdminClient(bootstrap_servers=bootstrap, client_id="greencompute-admin")
    created = []
    try:
        for name in TOPICS:
            try:
                admin.create_topics([NewTopic(name=name, num_partitions=partitions, replication_factor=replication)])
                created.append(name)
                log.info("created topic %s (%d partitions)", name, partitions)
            except TopicAlreadyExistsError:
                log.info("topic %s already exists", name)
    finally:
        admin.close()
    return created


def main(argv=None) -> int:
    configure_logging()
    ap = argparse.ArgumentParser()
    ap.add_argument("--bootstrap", default=config.KAFKA_BOOTSTRAP)
    ap.add_argument("--partitions", type=int, default=DEFAULT_PARTITIONS)
    a = ap.parse_args(argv)
    create_topics(a.bootstrap, a.partitions)
    return 0


if __name__ == "__main__":
    sys.exit(main())
