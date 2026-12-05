"""Create all Kafka topics from contracts/kafka-topics.yaml."""

from __future__ import annotations

import sys
import time

from cryptoguard_common.config import load_config
from cryptoguard_common.contracts import topic_registry
from cryptoguard_common.log import get_logger

log = get_logger("scripts.create_topics")
HOUR_MS = 3600 * 1000


def main(replication: int = 1) -> int:
    from confluent_kafka.admin import AdminClient, NewTopic  # type: ignore[import-untyped]

    cfg = load_config()
    reg = topic_registry()
    defaults = reg["defaults"].get(cfg.get("profile", "local"), reg["defaults"]["local"])
    bootstrap = cfg["kafka"]["bootstrap_servers"]
    admin = AdminClient({"bootstrap.servers": bootstrap})

    for attempt in range(30):
        try:
            existing = set(admin.list_topics(timeout=5).topics)
            break
        except Exception as exc:  # noqa: BLE001
            log.info("waiting for Kafka (%d/30): %s", attempt + 1, exc)
            time.sleep(2)
    else:
        log.error("Kafka unreachable at %s", bootstrap)
        return 1

    new_topics = []
    for entry in reg["topics"]:
        name = entry["name"]
        if name in existing:
            continue
        parts = int(entry.get("partitions", defaults["partitions"]))
        reps = int(entry.get("replicas", replication))
        ret_h = int(entry.get("retention_hours", 72))
        new_topics.append(
            NewTopic(
                name,
                num_partitions=parts,
                replication_factor=reps,
                config={"retention.ms": str(ret_h * HOUR_MS)},
            )
        )

    if not new_topics:
        log.info("All %d topics already exist.", len(reg["topics"]))
        return 0

    for name, fut in admin.create_topics(new_topics).items():
        try:
            fut.result()
            log.info("created topic %s", name)
        except Exception as exc:  # noqa: BLE001
            log.error("failed creating topic %s: %s", name, exc)
            return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
