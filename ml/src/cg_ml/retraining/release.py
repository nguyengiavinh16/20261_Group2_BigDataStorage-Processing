"""Reviewed release of an accepted candidate. Serialized against the retraining worker."""

import argparse

from cg_ml.scoring import MODEL_NAME, promote
from cryptoguard_common.timeutil import now_us


def release(key, runs, registry):
    with runs.lock() as lease:
        row = runs.get(key)
        if (
            row is None
            or row.get("offline")
            or row.get("status") not in {"AWAITING_REVIEW", "PROMOTED"}
            or not row.get("decision", {}).get("passed")
        ):
            raise ValueError(
                "release requires an online candidate that passed policy and is awaiting review"
            )
        version = row["candidate_version"]
        current = registry.champion()
        if row["status"] == "PROMOTED" and current == version:
            return row
        if current != version and current != row["base_version"]:
            raise ValueError("champion changed after evaluation; compare again before releasing")
        info = registry.client.get_model_version(MODEL_NAME, version)
        if info.run_id != row["mlflow_run_id"] or info.tags.get("retraining_run_key") != key:
            raise ValueError("candidate version no longer matches the reviewed training run")
        lease.check()
        if current != version:
            promote(registry.cfg["mlflow"]["tracking_uri"], version)
        return runs.save(
            key,
            {
                "status": "PROMOTED",
                "previous_champion": row["base_version"],
                "promoted_at_ts_us": now_us(),
            },
        )


def main(argv=None):
    from pymongo import MongoClient

    from cg_ml.retraining.registry import ModelRegistry
    from cg_ml.retraining.settings import configuration
    from cg_ml.retraining.state import MongoRuns

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--run-key", required=True)
    parser.add_argument(
        "--approve",
        action="store_true",
        required=True,
        help="operator confirms the report has been reviewed",
    )
    args = parser.parse_args(argv)
    cfg = configuration()
    with MongoClient(cfg["mongo"]["uri"], serverSelectionTimeoutMS=3000) as client:
        result = release(
            args.run_key,
            MongoRuns(client[cfg["mongo"]["db"]], cfg["retraining"]),
            ModelRegistry(cfg),
        )
    print(f"{MODEL_NAME}/{result['candidate_version']} is now champion")


if __name__ == "__main__":
    main()
