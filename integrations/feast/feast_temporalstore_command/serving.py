# SPDX-License-Identifier: Apache-2.0
"""Run the standard Feast CLI with bounded timestamp reuse in the HTTP server."""

import sys
from contextlib import contextmanager
from contextvars import ContextVar
from datetime import datetime, timezone
from importlib import import_module
from importlib.metadata import distribution


_TIMESTAMP_CACHE_LIMIT = 128


def _format_feast_067_timestamp(seconds, nanos):
    if seconds == 0 and nanos == 0:
        return "1970-01-01T00:00:00Z"
    date = datetime.fromtimestamp(seconds, tz=timezone.utc)
    # Preserve the platform's strftime padding for years below 1000.
    base = date.isoformat()[:-6] if date.year >= 1000 else date.strftime("%Y-%m-%dT%H:%M:%S")
    if nanos == 0:
        return base + "Z"
    if nanos % 1_000_000 == 0:
        return base + ".%03dZ" % (nanos // 1_000_000)
    if nanos % 1_000 == 0:
        return base + ".%06dZ" % (nanos // 1_000)
    return base + ".%09dZ" % nanos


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

    active_cache = ContextVar("feast_timestamp_cache", default=None)
    use_isoformat = (
        getattr(format_timestamp, "__module__", None) == feature_server_utils.__name__
        and distribution("feast").version == "0.67.0"
    )

    def cached_timestamp(timestamp):
        cache = active_cache.get()
        if cache is None:
            return format_timestamp(timestamp)
        key = (timestamp.seconds, timestamp.nanos)
        formatted = cache.get(key)
        if formatted is None:
            formatted = (
                _format_feast_067_timestamp(*key) if use_isoformat else format_timestamp(timestamp)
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
