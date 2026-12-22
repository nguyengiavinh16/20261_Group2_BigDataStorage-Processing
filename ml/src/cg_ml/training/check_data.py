"""Can MLS-08 train on this export? Prints coverage and the verdict, trains nothing.

python -m cg_ml.training.check_data --features gold_features.parquet --events pump_cases.csv
"""

from __future__ import annotations

import argparse
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path

from cg_ml.training import dataset as ds
from cg_ml.training import models as m
from cg_ml.training.provenance import add_input_options, select_input
from cg_ml.training.settings import load_training_config
from cg_ml.training.train import load_event_set, read_event_rows, read_features
from cryptoguard_common.config import load_config
from cryptoguard_common.reference import USD_QUOTES


def day(ts_us: int) -> str:
    return datetime.fromtimestamp(ts_us / 1e6, tz=timezone.utc).strftime("%Y-%m-%d")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--features", required=True, type=Path)
    events = parser.add_mutually_exclusive_group()
    events.add_argument("--events", type=Path, help="required for historical training")
    events.add_argument("--dataset-dir", type=Path)
    add_input_options(parser)
    parser.add_argument("--exchange", default="binance")
    parser.add_argument(
        "--split-mode", choices=["auto", "event_time", "single_day_demo"], default="auto"
    )
    parser.add_argument(
        "--with-rule",
        action="store_true",
        help="also run detector.pump_rule on these rows (offline, informational; not a replay result)",
    )
    from cg_ml.training import case_study as cs

    cs.add_model_arguments(parser)
    args = parser.parse_args(argv)
    cs.validate_arguments(parser, args)
    cfg = load_config()
    if args.dataset_dir:
        from cg_ml.training.dataset_links import load_package

        args.events, _ = load_package(args.dataset_dir, cfg)
        print("Package URL metadata checked; downloaded data have NOT been verified.")

    raw = read_features(args.features)
    if args.model == "isolation-forest":
        if not args.events:
            parser.error("--events or --dataset-dir is required for an IsolationForest case study")
        try:
            cs.split(
                raw,
                read_event_rows(args.events),
                symbol=args.symbol,
                event_id=args.event_id,
                exchange=args.exchange,
                budget=cfg["data_budget"],
                min_usd_fraction=cs.options(cfg)["min_usd_fraction"],
            )
        except ValueError as exc:
            print(f"VERDICT: cannot run exploratory IsolationForest ({exc})")
            return 1
        print("VERDICT: ready for exploratory IsolationForest case study; conclusive=false")
        return 0
    try:
        rows, source, counts = select_input(raw, args)
        print(f"selected source={source}, available={counts}")
        if source == "live":
            from cg_ml.training.live import live_split

            if args.split_mode != "auto" or args.with_rule:
                raise ValueError("live diagnostics require auto without --with-rule")
            train, test, active = live_split(rows, load_training_config())
            print(
                f"VERDICT: OK live_anomaly_diagnostic train={len(train)} test={len(test)} features={active} conclusive=false"
            )
            return 0
    except ValueError as exc:
        print(f"VERDICT: {exc}")
        return 1
    if not args.events:
        parser.error("--events is required for historical training")
    print(f"feature rows: {len(raw)} total, {len(rows)} usable (60s, complete, {args.exchange})")
    if rows.empty:
        print("VERDICT: no usable rows")
        return 1
    print(
        f"symbols: {rows['symbol'].nunique()} | {day(rows.window_start_ts_us.min())} .. {day(rows.window_start_ts_us.max())}"
    )
    print("rows per day:", dict(sorted(Counter(day(t) for t in rows.window_start_ts_us).items())))
    print(f"volume_z null: {rows['volume_z'].isna().mean():.0%}")
    if rows["volume_z"].isna().all():
        print("VERDICT: Gold baselines missing (BAT-05)")
        return 1

    usd = ds.usd_symbols(rows)
    event_set = load_event_set(args.events, usd_symbols=usd)
    reasons = Counter(r.reason.split(":")[0] for r in event_set.rejected)
    via_usd = [e for e in event_set.events if e.symbol.split("-")[-1] not in USD_QUOTES]
    print(f"symbols with USD volume in the features: {sorted(usd)}")
    print(f"events: {len(event_set.events)} accepted, rejected {dict(reasons)}")
    print(f"events accepted through USD-converted volume (non-USD quote): {len(via_usd)}")
    wanted = [e for e in event_set.events if e.exchange == args.exchange]
    missing = [e for e in wanted if e.symbol not in set(rows["symbol"])]
    usable = ds.usable_events(rows, wanted)
    print(f"events with symbol absent from features: {len(missing)}")
    print(f"events with at least one labelled window: {len(usable)}")
    days = sorted({day(e.start_ts_us) for e in usable})
    print(f"distinct event days: {len(days)} {days[:10]}")
    if args.with_rule and usable:
        rule = load_config()["detector"]["pump_rule"]
        res = m.event_metrics(m.rule_alerts(rows, rule), ds.Split("all", rows, usable))
        print(
            f"rule {rule['version']} on these rows (OFFLINE, {len(usable)} event(s): not conclusive): "
            f"detected {res['detected_events']}/{res['n_events']}, "
            f"median_delay_s={res['median_delay_s']}, "
            f"false_alerts/day={res['false_alerts_per_day']:.2f}, alerts={res['n_alerts']}"
        )
    if args.split_mode == "single_day_demo" or (args.split_mode == "auto" and len(days) == 1):
        options = load_training_config()
        try:
            plan = ds.single_day_plan(
                rows,
                usable,
                min_normal_rows=options["single_day_min_normal_rows"],
                guard_minutes=options["single_day_normal_guard_minutes"],
            )
        except ValueError as exc:
            print(f"VERDICT: cannot run single_day_demo ({exc})")
            return 1
        print(
            f"single_day_demo: {len(plan.normal_train.rows)} pre-event normal windows, "
            f"{len(plan.supervised_fit.rows)} supervised fit windows, "
            f"{len(plan.diagnostic.rows)} diagnostic windows"
        )
        print(
            "VERDICT: OK to train in single_day_demo; XGBoost metrics are in-sample, conclusive=false"
        )
        return 0
    if len(days) < 3:
        print("VERDICT: cannot split by time (need pump events on >= 3 days with feature rows)")
        return 1
    print(
        "VERDICT: OK to run cg_ml.training.train"
        + ("" if len(usable) >= 15 else " (few events: result will be inconclusive)")
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
