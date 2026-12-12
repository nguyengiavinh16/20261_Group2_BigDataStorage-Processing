"""Create all topics from contracts/kafka-topics.yaml on a local Kafka broker (e.g. Docker Compose)."""

from __future__ import annotations

import argparse

from cryptoguard_common.config import load_config
from cryptoguard_common.contracts import topic_registry
from cryptoguard_common.log import get_logger

log = get_logger("infra.create_topics_local")


def main(argv: list[str] | None = None) -> int:
    from confluent_kafka.admin import AdminClient, NewTopic

    parser = argparse.ArgumentParser(description="Create local Kafka topics from contracts/kafka-topics.yaml")
    parser.add_argument("--bootstrap-server", default=None)
    parser.add_argument("--profile", default="local", choices=["local", "cloud"])
    args = parser.parse_args(argv)

    cfg = load_config(args.profile)
    bootstrap = args.bootstrap_server or cfg["kafka"]["bootstrap_servers"]
    reg = topic_registry()
    defaults = reg["defaults"][args.profile]
    admin = AdminClient({"bootstrap.servers": bootstrap})

    existing = set(admin.list_topics(timeout=15).topics.keys())
    to_create = []
    for entry in reg["topics"]:
        name = entry["name"]
        if name in existing:
            continue
        partitions = int(entry.get("partitions", defaults["partitions"]))
        replicas = int(defaults["replicas"])
        retention_ms = int(entry["retention_hours"]) * 3_600_000
        to_create.append(
            NewTopic(
                name,
                num_partitions=partitions,
                replication_factor=replicas,
                config={"retention.ms": str(retention_ms)},
            )
        )

    if not to_create:
        log.info(f"all {len(reg['topics'])} topics already exist on {bootstrap}")
        return 0

    futures = admin.create_topics(to_create)
    for name, fut in futures.items():
        fut.result()
        log.info(f"created topic {name}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
