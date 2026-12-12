"""Compare DET-08 off/on with contract samples and synthetic Redis values, offline."""

import json
from dataclasses import asdict, replace

from cryptoguard_common.config import load_config
from cryptoguard_common.contracts import validate
from cryptoguard_common.paths import contracts_dir
from cryptoguard_common.timeutil import US_PER_SECOND
from detector.baseline import ScoredFeature
from detector.cases import advance_case, build_alert
from detector.onchain import InflowBook, InflowSettings, InflowWindow, enrich_pump


def sample(name: str) -> dict:
    path = contracts_dir() / "samples" / f"{name}.valid.jsonl"
    record = json.loads(path.read_bytes().splitlines()[0])
    validate(record, f"{name}.v1")
    return record


def simulation_inputs():
    # These overrides belong only to this experiment. The market job never loads them.
    cfg = load_config(
        "local",
        env={
            "CG_DETECTOR__INFLOW__ENABLED": "true",
            "CG_DETECTOR__INFLOW__WINDOW_MINUTES": "10",
            "CG_DETECTOR__INFLOW__MIN_RISK": "0.60",
            "CG_DETECTOR__INFLOW__THRESHOLD_USD": "20000",
            "CG_DETECTOR__INFLOW__MAX_BOOST": "0.05",
            "CG_DETECTOR__INFLOW__MAX_AGE_DAYS": "2",
            "CG_DETECTOR__INFLOW__RULE_VERSION": "pump-v2-inflow-sim",
        },
    )["detector"]
    transfer = sample("onchain_transfer")
    wallet = sample("wallet_risk") | {"computed_at_ts_us": transfer["ingest_ts_us"]}
    validate(wallet, "wallet_risk.v1")
    wallets = {
        f"exchange_wallet:{transfer['to_address']}": "binance",
        f"wallet_risk:{transfer['from_address']}": json.dumps(wallet),
    }
    # Select a high pump near the critical boundary to exercise severity recomputation.
    feature = sample("symbol_features_1m") | {"volume_z": 5.6, "taker_buy_ratio": 0.80}
    validate(feature, "symbol_features_1m.v1")
    window = InflowWindow(
        InflowSettings(**cfg["inflow"]), feature["window_end_ts_us"], feature["computed_at_ts_us"]
    )
    return cfg, window, transfer, wallets, ScoredFeature(feature, "redis", "hit")


def simulate() -> dict:
    cfg, window, transfer, wallets, scored = simulation_inputs()
    progress, hit = advance_case(
        None,
        scored,
        cfg["pump_rule"],
        cfg["dump_rule"],
        gap_us=cfg["case_merge_minutes"] * 60 * US_PER_SECOND,
    )
    if hit is None:
        raise ValueError("The synthetic feature no longer triggers the configured pump rule")

    def alert(book: InflowBook) -> dict:
        timestamp = window.decision_ts_us
        decision = enrich_pump(hit, book.attach(scored), detected_at_ts_us=timestamp)
        result = build_alert(
            decision, scored.feature, progress.case.case_id, detected_at_ts_us=timestamp
        )
        validate(result, "alert.v1")
        return result

    key = transfer["token_address"]
    off = InflowBook(replace(window, settings=replace(window.settings, enabled=False)))
    off.observe((key, transfer), wallets.get)
    unmodified = InflowBook(window)
    original = wallets | {
        f"wallet_risk:{transfer['from_address']}": json.dumps(sample("wallet_risk"))
    }
    unmodified.observe((key, transfer), original.get)
    book = InflowBook(window)
    step = scored.feature["window_seconds"] * US_PER_SECOND
    following = InflowBook(
        replace(
            window,
            window_end_ts_us=window.window_end_ts_us + step,
            decision_ts_us=window.decision_ts_us + step,
        )
    )
    # The cancellation arrives after the first decision. Replay the same history
    # as of both cutoffs so the second decision cannot rewrite the first alert.
    confirmed_at = transfer["ingest_ts_us"]
    history = [
        ("pending", transfer["block_ts_us"]),
        ("confirmed", confirmed_at),
        ("confirmed", confirmed_at + US_PER_SECOND),
        ("retracted", window.decision_ts_us + US_PER_SECOND),
        ("retracted", window.decision_ts_us + 2 * US_PER_SECOND),
    ]
    totals = []
    for status, timestamp in history:
        record = transfer | {"status": status, "ingest_ts_us": timestamp}
        validate(record, "onchain_transfer.v1")
        book.observe((key, record), wallets.get)
        following.observe((key, record), wallets.get)
        totals.append(
            {
                "status": status,
                "ingest_ts_us": timestamp,
                "usd": float(following.totals.get(scored.feature["exchange"], 0)),
            }
        )
    return {
        "simulation": True,
        "window": asdict(window),
        "original_wallet": dict(unmodified.counts),
        "simulated_wallet_computed_at_ts_us": transfer["ingest_ts_us"],
        "totals": totals,
        "counts_at_alert": dict(book.counts),
        "next_decision_ts_us": following.window.decision_ts_us,
        "counts": dict(following.counts),
        "alerts": {"off": alert(off), "on": alert(book)},
    }


if __name__ == "__main__":
    print(json.dumps(simulate(), indent=2, allow_nan=False))
