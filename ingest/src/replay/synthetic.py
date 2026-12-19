"""Pure synthetic market-manipulation event generator for P2 replay evaluation (owner: R2).

Generates deterministic, labeled CanonicalTrade v1 events for:
- ``pump_and_dump``: coordinated price ramp, elevated volume, taker-buy dominance, optional dump phase.
- ``wash_trading``: elevated volume at near-flat price, balanced alternating sides, round lot sizes.
- ``background``: calm baseline trades for standalone ``--inject-only`` demos.

Zero Kafka or network I/O; every generated trade is validated against ``canonical_trade.v1``.
"""

from __future__ import annotations

import json
import math
import random
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path

from cryptoguard_common.contracts import validate
from cryptoguard_common.reference import USD_QUOTES, symbol_map
from cryptoguard_common.timeutil import US_PER_SECOND, now_us

VALID_TYPOLOGIES = ("pump_and_dump", "wash_trading")
_WASH_ROUND_LOTS = (0.1, 0.5, 1.0, 5.0, 10.0)


@dataclass(frozen=True)
class SyntheticEventSpec:
    """Specification for one synthetic manipulation event to inject into replay."""

    event_key: str
    typology: str
    native_symbol: str
    start_ts_us: int
    duration_seconds: int = 60
    base_price: float = 100.0
    base_trade_qty: float = 1.0
    intensity: float = 2.0
    trade_count: int = 60
    taker_buy_ratio: float | None = None
    dump_duration_seconds: int = 0
    dump_drop_pct: float = 0.0
    seed: int = 42

    def __post_init__(self) -> None:
        norm_symbol = self.native_symbol.strip().upper()
        object.__setattr__(self, "native_symbol", norm_symbol)
        if self.typology not in VALID_TYPOLOGIES:
            raise ValueError(
                f"Invalid typology {self.typology!r}; expected one of {VALID_TYPOLOGIES}"
            )
        if not self.event_key or not self.event_key.strip():
            raise ValueError("event_key must be a non-empty string")
        if ("binance", norm_symbol) not in symbol_map():
            raise ValueError(
                f"binance native symbol {norm_symbol!r} is not in contracts/reference/symbol_map.csv"
            )
        if self.start_ts_us < 1_500_000_000_000_000:
            raise ValueError(
                f"start_ts_us must be epoch microseconds UTC >= 1.5e15, got {self.start_ts_us}"
            )
        if self.duration_seconds <= 0:
            raise ValueError(f"duration_seconds must be > 0, got {self.duration_seconds}")
        if not (math.isfinite(self.base_price) and self.base_price > 0):
            raise ValueError(f"base_price must be finite and > 0, got {self.base_price}")
        if not (math.isfinite(self.base_trade_qty) and self.base_trade_qty > 0):
            raise ValueError(f"base_trade_qty must be finite and > 0, got {self.base_trade_qty}")
        if not (math.isfinite(self.intensity) and self.intensity > 0):
            raise ValueError(f"intensity must be finite and > 0, got {self.intensity}")
        if self.trade_count < 1:
            raise ValueError(f"trade_count must be >= 1, got {self.trade_count}")
        if self.taker_buy_ratio is not None and not (0.0 <= self.taker_buy_ratio <= 1.0):
            raise ValueError(f"taker_buy_ratio must be within [0, 1], got {self.taker_buy_ratio}")
        if self.dump_duration_seconds < 0:
            raise ValueError(
                f"dump_duration_seconds must be >= 0, got {self.dump_duration_seconds}"
            )
        if not (math.isfinite(self.dump_drop_pct) and 0.0 <= self.dump_drop_pct < 100.0):
            raise ValueError(f"dump_drop_pct must be within [0, 100), got {self.dump_drop_pct}")


def _short_event_key(event_key: str) -> str:
    cleaned = "".join(ch if ch.isalnum() or ch in "-_" else "-" for ch in event_key.strip())
    cleaned = cleaned.strip("-_") or "evt"
    # Keep trade_id <= 64 chars: "syn-" (4) + short_key (<= 52) + "-" (1) + idx (6) = 63
    return cleaned[:52]


def _build_canonical_trade(
    *,
    native_symbol: str,
    event_key: str,
    idx: int,
    price: float,
    qty: float,
    taker_side: str,
    event_ts_us: int,
    run_id: str,
    ingest_ts_us: int,
) -> dict:
    info = symbol_map()[("binance", native_symbol)]
    price_f = float(price)
    qty_f = float(qty)
    quote_qty = price_f * qty_f
    trade_id = f"syn-{_short_event_key(event_key)}-{idx:06d}"
    trade = {
        "schema_version": "1.0",
        "event_id": f"binance:{native_symbol}:{trade_id}",
        "exchange": "binance",
        "symbol": info.symbol,
        "base": info.base,
        "quote": info.quote,
        "native_symbol": native_symbol,
        "trade_id": trade_id,
        "price": price_f,
        "qty": qty_f,
        "quote_qty": quote_qty,
        "quote_qty_usd": quote_qty if info.quote in USD_QUOTES else None,
        "taker_side": taker_side,
        "event_ts_us": int(event_ts_us),
        "ingest_ts_us": int(ingest_ts_us),
        "replay_run_id": run_id,
    }
    validate(trade, "canonical_trade.v1")
    return trade


def _assign_sides(count: int, buy_ratio: float, rng: random.Random) -> list[str]:
    if count <= 0:
        return []
    n_buy = round(count * buy_ratio)
    n_buy = max(0, min(count, n_buy))
    sides = ["buy"] * n_buy + ["sell"] * (count - n_buy)
    rng.shuffle(sides)
    return sides


def _summarize_label(
    spec: SyntheticEventSpec,
    *,
    run_id: str,
    trades: Sequence[dict],
    peak_ts_us: int,
    peak_price: float,
    actual_dump_drop_pct: float,
) -> dict:
    info = symbol_map()[("binance", spec.native_symbol)]
    total_quote_qty = sum(t["quote_qty"] for t in trades)
    total_quote_usd = (
        sum(t["quote_qty_usd"] for t in trades if t["quote_qty_usd"] is not None)
        if info.quote in USD_QUOTES
        else None
    )
    buy_count = sum(1 for t in trades if t["taker_side"] == "buy")
    taker_buy_ratio = buy_count / len(trades) if trades else 0.0
    price_change_pct = ((peak_price - spec.base_price) / spec.base_price) * 100.0
    return {
        "event_key": spec.event_key,
        "typology": spec.typology,
        "exchange": "binance",
        "symbol": info.symbol,
        "native_symbol": spec.native_symbol,
        "replay_run_id": run_id,
        "intensity": spec.intensity,
        "start_ts_us": trades[0]["event_ts_us"] if trades else spec.start_ts_us,
        "peak_ts_us": int(peak_ts_us),
        "end_ts_us": trades[-1]["event_ts_us"] if trades else spec.start_ts_us,
        "base_price": round(spec.base_price, 8),
        "peak_price": round(peak_price, 8),
        "price_change_pct": round(price_change_pct, 4),
        "dump_drop_pct": round(actual_dump_drop_pct, 4),
        "trade_count": len(trades),
        "total_quote_qty": round(total_quote_qty, 8),
        "total_quote_qty_usd": round(total_quote_usd, 8) if total_quote_usd is not None else None,
        "taker_buy_ratio": round(taker_buy_ratio, 4),
        "is_synthetic": True,
    }


def generate_pump_and_dump(
    spec: SyntheticEventSpec,
    *,
    run_id: str,
    ingest_ts_us: int | None = None,
) -> tuple[list[dict], dict]:
    """Generate a synthetic pump (and optional dump) event returning ``(trades, label_dict)``."""
    if spec.typology != "pump_and_dump":
        raise ValueError(f"Expected typology='pump_and_dump', got {spec.typology!r}")
    rng = random.Random(spec.seed)
    ingest_us = now_us() if ingest_ts_us is None else int(ingest_ts_us)
    duration_us = spec.duration_seconds * US_PER_SECOND
    pump_buy_ratio = (
        spec.taker_buy_ratio
        if spec.taker_buy_ratio is not None
        else min(0.98, 0.72 + 0.08 * spec.intensity)
    )
    pump_sides = _assign_sides(spec.trade_count, pump_buy_ratio, rng)
    target_surge_frac = 0.10 * spec.intensity

    trades: list[dict] = []
    peak_price = spec.base_price
    peak_ts_us = spec.start_ts_us

    for idx in range(spec.trade_count):
        progress = 1.0 if spec.trade_count == 1 else idx / (spec.trade_count - 1)
        ts_us = spec.start_ts_us + int(round(progress * max(0, duration_us - 1_000)))
        jitter = rng.uniform(-0.002, 0.002) if progress not in (0.0, 1.0) else 0.0
        price = max(
            spec.base_price * 0.01, spec.base_price * (1.0 + target_surge_frac * progress + jitter)
        )
        qty = spec.base_trade_qty * spec.intensity * rng.uniform(0.75, 1.35)
        trade = _build_canonical_trade(
            native_symbol=spec.native_symbol,
            event_key=spec.event_key,
            idx=idx,
            price=price,
            qty=qty,
            taker_side=pump_sides[idx],
            event_ts_us=ts_us,
            run_id=run_id,
            ingest_ts_us=ingest_us,
        )
        trades.append(trade)
        if price >= peak_price:
            peak_price = price
            peak_ts_us = ts_us

    actual_dump_drop_pct = 0.0
    if spec.dump_duration_seconds > 0:
        dump_count = max(1, spec.trade_count // 2)
        dump_drop_pct = (
            spec.dump_drop_pct if spec.dump_drop_pct > 0 else min(60.0, 8.0 * spec.intensity)
        )
        dump_drop_frac = dump_drop_pct / 100.0
        dump_start_us = spec.start_ts_us + duration_us
        dump_duration_us = spec.dump_duration_seconds * US_PER_SECOND
        dump_sides = _assign_sides(dump_count, 0.15, rng)  # ~0.85 taker sell dominance
        min_dump_price = peak_price

        for j in range(dump_count):
            progress = 1.0 if dump_count == 1 else j / (dump_count - 1)
            ts_us = dump_start_us + int(round(progress * max(0, dump_duration_us - 1_000)))
            jitter = rng.uniform(-0.002, 0.002) if progress not in (0.0, 1.0) else 0.0
            factor = max(0.05, 1.0 - dump_drop_frac * progress + jitter)
            price = peak_price * factor
            qty = spec.base_trade_qty * spec.intensity * rng.uniform(0.7, 1.25)
            trade = _build_canonical_trade(
                native_symbol=spec.native_symbol,
                event_key=spec.event_key,
                idx=spec.trade_count + j,
                price=price,
                qty=qty,
                taker_side=dump_sides[j],
                event_ts_us=ts_us,
                run_id=run_id,
                ingest_ts_us=ingest_us,
            )
            trades.append(trade)
            if price < min_dump_price:
                min_dump_price = price
        actual_dump_drop_pct = ((peak_price - min_dump_price) / peak_price) * 100.0

    label = _summarize_label(
        spec,
        run_id=run_id,
        trades=trades,
        peak_ts_us=peak_ts_us,
        peak_price=peak_price,
        actual_dump_drop_pct=actual_dump_drop_pct,
    )
    return trades, label


def generate_wash_trading(
    spec: SyntheticEventSpec,
    *,
    run_id: str,
    ingest_ts_us: int | None = None,
) -> tuple[list[dict], dict]:
    """Generate a synthetic wash-trading event (flat price, balanced sides, round quantities)."""
    if spec.typology != "wash_trading":
        raise ValueError(f"Expected typology='wash_trading', got {spec.typology!r}")
    rng = random.Random(spec.seed)
    ingest_us = now_us() if ingest_ts_us is None else int(ingest_ts_us)
    duration_us = spec.duration_seconds * US_PER_SECOND
    if spec.taker_buy_ratio is None:
        sides = ["buy" if idx % 2 == 0 else "sell" for idx in range(spec.trade_count)]
    else:
        sides = _assign_sides(spec.trade_count, spec.taker_buy_ratio, rng)

    trades: list[dict] = []
    peak_price = spec.base_price
    peak_ts_us = spec.start_ts_us

    for idx in range(spec.trade_count):
        progress = 1.0 if spec.trade_count == 1 else idx / (spec.trade_count - 1)
        ts_us = spec.start_ts_us + int(round(progress * max(0, duration_us - 1_000)))
        # Keep price oscillating tightly within ±0.15% around base_price
        osc = 0.0015 * math.sin(idx * 1.1)
        jitter = rng.uniform(-0.0005, 0.0005)
        offset = max(-0.0015, min(0.0015, osc + jitter))
        price = spec.base_price * (1.0 + offset)
        round_lot = rng.choice(_WASH_ROUND_LOTS)
        qty = spec.base_trade_qty * spec.intensity * round_lot
        trade = _build_canonical_trade(
            native_symbol=spec.native_symbol,
            event_key=spec.event_key,
            idx=idx,
            price=price,
            qty=qty,
            taker_side=sides[idx],
            event_ts_us=ts_us,
            run_id=run_id,
            ingest_ts_us=ingest_us,
        )
        trades.append(trade)
        if price >= peak_price:
            peak_price = price
            peak_ts_us = ts_us

    label = _summarize_label(
        spec,
        run_id=run_id,
        trades=trades,
        peak_ts_us=peak_ts_us,
        peak_price=peak_price,
        actual_dump_drop_pct=0.0,
    )
    return trades, label


def generate_background_trades(
    native_symbol: str,
    *,
    start_ts_us: int,
    duration_seconds: int,
    base_price: float,
    base_trade_qty: float,
    trades_per_minute: int = 30,
    run_id: str,
    seed: int = 42,
    ingest_ts_us: int | None = None,
) -> list[dict]:
    """Generate calm baseline background trades for standalone ``--inject-only`` demos."""
    norm_symbol = native_symbol.strip().upper()
    if ("binance", norm_symbol) not in symbol_map():
        raise ValueError(
            f"binance native symbol {norm_symbol!r} is not in contracts/reference/symbol_map.csv"
        )
    if duration_seconds <= 0 or trades_per_minute <= 0:
        return []
    if not (math.isfinite(base_price) and base_price > 0):
        raise ValueError(f"base_price must be finite and > 0, got {base_price}")
    if not (math.isfinite(base_trade_qty) and base_trade_qty > 0):
        raise ValueError(f"base_trade_qty must be finite and > 0, got {base_trade_qty}")

    rng = random.Random(seed)
    ingest_us = now_us() if ingest_ts_us is None else int(ingest_ts_us)
    total_trades = max(1, int(round((duration_seconds / 60.0) * trades_per_minute)))
    duration_us = duration_seconds * US_PER_SECOND
    price = float(base_price)
    low_bound = base_price * 0.997
    high_bound = base_price * 1.003

    trades: list[dict] = []
    for idx in range(total_trades):
        progress = 0.0 if total_trades == 1 else idx / (total_trades - 1)
        ts_us = start_ts_us + int(round(progress * max(0, duration_us - 1_000)))
        step = rng.uniform(-0.0008, 0.0008)
        price = min(high_bound, max(low_bound, price * (1.0 + step)))
        qty = base_trade_qty * rng.uniform(0.5, 1.5)
        side = "buy" if rng.random() < 0.5 else "sell"
        trades.append(
            _build_canonical_trade(
                native_symbol=norm_symbol,
                event_key=f"bg-{norm_symbol.lower()}",
                idx=idx,
                price=price,
                qty=qty,
                taker_side=side,
                event_ts_us=ts_us,
                run_id=run_id,
                ingest_ts_us=ingest_us,
            )
        )
    return trades


def build_recall_sweep_specs(
    native_symbol: str,
    *,
    start_ts_us: int,
    count: int,
    typology: str = "pump_and_dump",
    intensities: Sequence[float] = (0.8, 1.2, 1.6, 2.0, 3.0, 5.0),
    base_price: float = 100.0,
    base_trade_qty: float = 1.0,
    duration_seconds: int = 60,
    gap_seconds: int = 300,
    dump_duration_seconds: int = 60,
    seed: int = 42,
) -> list[SyntheticEventSpec]:
    """Build ``count`` non-overlapping synthetic event specs cycling through ``intensities``."""
    if count < 0:
        raise ValueError(f"count must be >= 0, got {count}")
    if count == 0:
        return []
    if not intensities:
        raise ValueError("intensities must be non-empty")
    if gap_seconds < 0:
        raise ValueError(f"gap_seconds must be >= 0, got {gap_seconds}")
    eff_dump = dump_duration_seconds if typology == "pump_and_dump" else 0
    stride_us = (duration_seconds + eff_dump + gap_seconds) * US_PER_SECOND
    prefix = "pump" if typology == "pump_and_dump" else "wash"

    specs: list[SyntheticEventSpec] = []
    for idx in range(count):
        intensity = float(intensities[idx % len(intensities)])
        specs.append(
            SyntheticEventSpec(
                event_key=f"{prefix}-{idx:03d}-i{str(intensity).replace('.', 'p')}",
                typology=typology,
                native_symbol=native_symbol,
                start_ts_us=start_ts_us + idx * stride_us,
                duration_seconds=duration_seconds,
                base_price=base_price,
                base_trade_qty=base_trade_qty,
                intensity=intensity,
                dump_duration_seconds=eff_dump,
                seed=seed + idx,
            )
        )
    return specs


def generate_synthetic_stream(
    specs: Sequence[SyntheticEventSpec],
    *,
    run_id: str,
    ingest_ts_us: int | None = None,
) -> tuple[list[dict], list[dict]]:
    """Generate all synthetic events sorted strictly by ``(event_ts_us, event_id)``."""
    ingest_us = now_us() if ingest_ts_us is None else int(ingest_ts_us)
    all_trades: list[dict] = []
    labels: list[dict] = []
    for spec in specs:
        if spec.typology == "pump_and_dump":
            trades, label = generate_pump_and_dump(spec, run_id=run_id, ingest_ts_us=ingest_us)
        else:
            trades, label = generate_wash_trading(spec, run_id=run_id, ingest_ts_us=ingest_us)
        all_trades.extend(trades)
        labels.append(label)
    all_trades.sort(key=lambda t: (t["event_ts_us"], t["event_id"]))
    return all_trades, labels


def load_specs_from_json(path: str | Path) -> list[SyntheticEventSpec]:
    """Load a list of ``SyntheticEventSpec`` records from a JSON file."""
    raw = json.loads(Path(path).read_text(encoding="utf-8"))
    if not isinstance(raw, list):
        raise ValueError(f"Expected a JSON array of event specs in {path}")
    specs: list[SyntheticEventSpec] = []
    for idx, item in enumerate(raw):
        if not isinstance(item, dict):
            raise ValueError(f"Spec entry {idx} in {path} must be a JSON object")
        specs.append(SyntheticEventSpec(**item))
    return specs


def write_ground_truth(labels: Sequence[dict], path: str | Path) -> None:
    """Write synthetic ground-truth labels as JSON (``.json``) or JSONL (``.jsonl``)."""
    out = Path(path)
    out.parent.mkdir(parents=True, exist_ok=True)
    if out.suffix.lower() == ".jsonl":
        lines = [json.dumps(label, ensure_ascii=False) for label in labels]
        out.write_text("\n".join(lines) + ("\n" if lines else ""), encoding="utf-8")
    else:
        out.write_text(json.dumps(list(labels), indent=2, ensure_ascii=False), encoding="utf-8")
