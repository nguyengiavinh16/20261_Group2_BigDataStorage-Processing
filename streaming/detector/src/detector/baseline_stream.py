"""PyFlink adapter for Redis lookup and keyed EMA state."""

import logging
from dataclasses import replace

from pyflink.common import Types
from pyflink.datastream.functions import KeyedProcessFunction
from pyflink.datastream.state import ValueStateDescriptor
from redis import Redis
from redis.backoff import NoBackoff
from redis.exceptions import RedisError
from redis.retry import Retry

from cryptoguard_common.log import get_logger, log_kv
from detector.baseline import BaselineSettings, RedisBaselineReader, score_feature
from detector.features import feature_key
from detector.metrics import TimedRedisGet


class ScoreBaseline(KeyedProcessFunction):
    def __init__(self, redis_url: str, settings: BaselineSettings):
        self.redis_url = redis_url
        self.settings = settings

    def open(self, runtime_context):
        timeout = self.settings.socket_timeout_seconds
        self.client = Redis.from_url(
            self.redis_url,
            socket_connect_timeout=timeout,
            socket_timeout=timeout,
            retry=Retry(NoBackoff(), 0),
        )
        metrics = runtime_context.get_metrics_group()
        self.lookups = metrics.counter("cg_detector_baseline_lookups_total")
        self.reader = RedisBaselineReader(
            TimedRedisGet(self.client.get, metrics), self.settings, redis_errors=(RedisError,)
        )
        self.ema = runtime_context.get_state(
            ValueStateDescriptor("detector-volume-ema", Types.PICKLED_BYTE_ARRAY())
        )
        self.missing = metrics.counter("cg_detector_baseline_missing_total")
        self.errors = metrics.counter("cg_detector_redis_errors_total")
        self.logger = get_logger(__name__)

    def close(self):
        self.client.close()

    def process_element(self, feature, ctx):
        minute = None
        if isinstance(feature, tuple):
            feature, minute = feature
        self.lookups.inc()
        lookup = self.reader.lookup(feature)
        if lookup.status == "redis_error":
            self.errors.inc()
            log_kv(
                self.logger,
                logging.WARNING,
                "redis_baseline_error",
                symbol=feature["symbol"],
                exchange=feature["exchange"],
                replay_run_id=feature.get("replay_run_id"),
                window_start_ts_us=feature["window_start_ts_us"],
            )
        scored, state = score_feature(feature, lookup, self.ema.value(), self.settings)
        self.ema.update(state)
        if scored.baseline_source is None:
            self.missing.inc()
        yield scored if minute is None else replace(scored, minute=minute)


def _key(row):
    return feature_key(row[0] if isinstance(row, tuple) else row)


def enrich_features(features, redis_url: str, settings: BaselineSettings):
    key_type = Types.TUPLE([Types.STRING(), Types.STRING(), Types.STRING()])
    return features.key_by(_key, key_type=key_type).process(ScoreBaseline(redis_url, settings))
