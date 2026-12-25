# CryptoGuard terminal

A single-page market terminal for the pump model (`cg-pump-model-gold`, R4's `ml_retrain_daily`):

- **Monitor**: replay of four test-period days (one-minute candles, volume, buy share, model score, alerts, SHAP
  explanation) or live BTC/ETH from the API.
- **Alerts / Case**: every test-period alert, checked against the announced-pump list.
- **Pump insights**: how the 314 labelled pumps played out.
- **Model**: test results, threshold, candidate comparison, feature effects, an in-page scorer.

cg-api serves it at `/terminal/` (the serving image runs `build.py`). Live data comes from the API:
`/symbols/{symbol}/features?exchange=binance`, `/alerts` (the detector's own alerts) and `/models/pump` (the
registered model the detector follows, read from MLflow). Without the API the page uses its embedded snapshot.

```
python serving/terminal/build.py            # -> serving/terminal/dist/index.html
```

`src/data.json.gz` is exported by `pipeline/gold_export.py` from the MinIO snapshot `tmp/ml/pump-history/<day>/`
and the registered model's artifacts; it recomputes every metric with `cg_batch.pump_compare.Benchmark` and stops
if they differ from the run's `comparison.json`. The page scores with the same XGBoost trees and look-back
features as the detector (`cg_ml.scoring.context_vector`).
