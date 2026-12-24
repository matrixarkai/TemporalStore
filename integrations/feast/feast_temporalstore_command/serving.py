# SPDX-License-Identifier: Apache-2.0
"""Run the standard Feast CLI with bounded timestamp reuse in the HTTP server."""

import sys
from contextlib import contextmanager
from contextvars import ContextVar
from datetime import datetime, timezone
from importlib import import_module
from importlib.metadata import distribution


_TIMESTAMP_CACHE_LIMIT = 128


def _format_feast_067_timestamp(seconds, nanos, timestamp, fallback):
    if seconds == 0 and nanos == 0:
        return "1970-01-01T00:00:00Z"
    instant = datetime.fromtimestamp(seconds, tz=timezone.utc)
    if instant.year < 1000:
        # Preserve the installed formatter's platform-dependent early-year padding.
        return fallback(timestamp)
    base = instant.isoformat()[:-6]
    if nanos == 0:
        return base + "Z"
    if nanos % 1_000_000 == 0:
        return f"{base}.{nanos // 1_000_000:03d}Z"
    if nanos % 1_000 == 0:
        return f"{base}.{nanos // 1_000:06d}Z"
    return f"{base}.{nanos:09d}Z"


@contextmanager
def cached_feast_timestamps():
    """Keep the stock converter and reuse its timestamp formatting per response."""
    try:
        feature_server_utils = import_module("feast.feature_server_utils")
    except ModuleNotFoundError as error:
        if error.name != "feast.feature_server_utils":
            raise
        yield
        return
    feature_server = import_module("feast.feature_server")

    convert = getattr(feature_server_utils, "convert_response_to_dict", None)
    format_timestamp = getattr(feature_server_utils, "_timestamp_to_str", None)
    if (
        not callable(convert) or not callable(format_timestamp)
        or getattr(feature_server, "convert_response_to_dict", None) is not convert
    ):
        # Some Feast releases use a different converter. Keep their serving path.
        yield
        return

    use_fast_formatter = (
        getattr(format_timestamp, "__module__", None) == feature_server_utils.__name__
        and distribution("feast").version == "0.67.0"
    )
    active_cache = ContextVar("feast_timestamp_cache", default=None)

    def cached_timestamp(timestamp):
        cache = active_cache.get()
        if cache is None:
            return format_timestamp(timestamp)
        key = (timestamp.seconds, timestamp.nanos)
        formatted = cache.get(key)
        if formatted is None:
            formatted = (
                _format_feast_067_timestamp(*key, timestamp, format_timestamp)
                if use_fast_formatter else format_timestamp(timestamp)
            )
            if len(cache) < _TIMESTAMP_CACHE_LIMIT:
                cache[key] = formatted
        return formatted

    def cached_conversion(response):
        token = active_cache.set({})
        try:
            return convert(response)
        finally:
            active_cache.reset(token)

    feature_server_utils._timestamp_to_str = cached_timestamp
    feature_server.convert_response_to_dict = cached_conversion
    try:
        yield
    finally:
        feature_server.convert_response_to_dict = convert
        feature_server_utils._timestamp_to_str = format_timestamp


def main():
    # Delegate options, authentication, routes and worker lifecycle to Feast.
    entry = next(entry for entry in distribution("feast").entry_points
                 if entry.group == "console_scripts" and entry.name == "feast")
    cli = entry.load()
    if "serve" in sys.argv[1:]:
        with cached_feast_timestamps():
            return cli()
    return cli()
