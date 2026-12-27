from datetime import datetime, timezone
from typing import Any

from db.es import get_es
from db.index import LOG_INDEX_NAME
from ingestion.schemas import LogLevel
from logger import get_logger
from schemas.analytics_schema import (
    SEVERITY_LEVELS,
    AnalyticsFilterParams,
    AppliedFilters,
    LogSummaryResponse,
    ServiceAnalyticsParams,
    ServiceComparisonResponse,
    ServiceDetailResponse,
    ServiceStatsItem,
    TimeSeriesParams,
    TimeSeriesPoint,
    TimeSeriesResponse,
    normalize_interval,
)

logger = get_logger(__name__)

# Elasticsearch caps default terms agg size; keep bounded for dashboard safety.
MAX_SERVICE_BUCKETS = 100
CALENDAR_INTERVALS = {"1h", "1d"}


def _empty_severity_counts() -> dict[LogLevel, int]:
    return {level: 0 for level in SEVERITY_LEVELS}


def _extract_total_hits(response: dict[str, Any]) -> int:
    total_raw = response.get("hits", {}).get("total", 0)
    if isinstance(total_raw, dict):
        return int(total_raw.get("value", 0))
    return int(total_raw)


def _extract_severity_counts(agg_obj: dict[str, Any] | None) -> dict[LogLevel, int]:
    counts = _empty_severity_counts()
    if not agg_obj:
        return counts
    for bucket in agg_obj.get("buckets", []):
        key = bucket.get("key")
        if key in counts:
            counts[key] = int(bucket.get("doc_count", 0))
    return counts


def _safe_rate(numerator: int, denominator: int) -> float:
    if denominator <= 0:
        return 0.0
    return round(numerator / denominator, 4)


def _to_applied_filters(params: AnalyticsFilterParams) -> AppliedFilters:
    return AppliedFilters(
        service=params.service,
        environment=params.environment,
        severity=params.severity,
        start_time=params.start_time,
        end_time=params.end_time,
    )


def build_filter_query(params: AnalyticsFilterParams) -> dict[str, Any]:
    """Build an Elasticsearch query clause from shared analytics filters."""
    filters: list[dict[str, Any]] = []

    if params.service:
        filters.append({"term": {"service": params.service}})

    if params.environment:
        filters.append({"term": {"environment": params.environment}})

    if params.severity:
        filters.append({"term": {"level": params.severity}})

    if params.start_time or params.end_time:
        time_range: dict[str, str] = {}
        if params.start_time:
            time_range["gte"] = params.start_time.isoformat()
        if params.end_time:
            time_range["lte"] = params.end_time.isoformat()
        filters.append({"range": {"timestamp": time_range}})

    return {"bool": {"filter": filters}} if filters else {"match_all": {}}


def _date_histogram_config(interval: str) -> dict[str, Any]:
    """Use calendar_interval for 1h/1d and fixed_interval for minute/6h buckets."""
    config: dict[str, Any] = {
        "field": "timestamp",
        "min_doc_count": 0,
    }
    if interval in CALENDAR_INTERVALS:
        config["calendar_interval"] = interval
    else:
        config["fixed_interval"] = interval
    return config


def _parse_bucket_timestamp(bucket: dict[str, Any]) -> datetime:
    key_as_string = bucket.get("key_as_string")
    if key_as_string:
        return datetime.fromisoformat(key_as_string.replace("Z", "+00:00"))
    epoch_ms = bucket.get("key", 0)
    return datetime.fromtimestamp(epoch_ms / 1000.0, tz=timezone.utc)


def _parse_timeseries_buckets(buckets: list[dict[str, Any]]) -> list[TimeSeriesPoint]:
    points: list[TimeSeriesPoint] = []
    prev_total: int | None = None

    for bucket in buckets:
        total = int(bucket.get("doc_count", 0))
        by_severity = _extract_severity_counts(bucket.get("by_severity"))
        error_count = by_severity["ERROR"]
        critical_count = by_severity["CRITICAL"]

        if prev_total is None:
            volume_change = 0
            percent_change = None
        else:
            volume_change = total - prev_total
            percent_change = (
                round((volume_change / prev_total) * 100, 2)
                if prev_total > 0
                else None
            )

        points.append(
            TimeSeriesPoint(
                timestamp=_parse_bucket_timestamp(bucket),
                total_logs=total,
                error_count=error_count,
                critical_count=critical_count,
                by_severity=by_severity,
                volume_change=volume_change,
                percent_change=percent_change,
            )
        )
        prev_total = total

    return points


def build_summary_query(params: AnalyticsFilterParams) -> dict[str, Any]:
    return {
        "size": 0,
        "track_total_hits": True,
        "query": build_filter_query(params),
        "aggs": {
            "by_severity": {
                "terms": {"field": "level", "size": len(SEVERITY_LEVELS)}
            },
            "by_service": {
                "terms": {"field": "service", "size": MAX_SERVICE_BUCKETS}
            },
        },
    }


def build_timeseries_query(params: TimeSeriesParams) -> dict[str, Any]:
    interval = normalize_interval(params.interval)
    return {
        "size": 0,
        "track_total_hits": True,
        "query": build_filter_query(params),
        "aggs": {
            "over_time": {
                "date_histogram": _date_histogram_config(interval),
                "aggs": {
                    "by_severity": {
                        "terms": {"field": "level", "size": len(SEVERITY_LEVELS)}
                    }
                },
            }
        },
    }


def build_service_comparison_query(params: AnalyticsFilterParams) -> dict[str, Any]:
    return {
        "size": 0,
        "track_total_hits": True,
        "query": build_filter_query(params),
        "aggs": {
            "by_service": {
                "terms": {"field": "service", "size": MAX_SERVICE_BUCKETS},
                "aggs": {
                    "by_severity": {
                        "terms": {"field": "level", "size": len(SEVERITY_LEVELS)}
                    }
                },
            }
        },
    }


def build_service_detail_query(params: TimeSeriesParams) -> dict[str, Any]:
    interval = normalize_interval(params.interval)
    return {
        "size": 0,
        "track_total_hits": True,
        "query": build_filter_query(params),
        "aggs": {
            "by_severity": {
                "terms": {"field": "level", "size": len(SEVERITY_LEVELS)}
            },
            "over_time": {
                "date_histogram": _date_histogram_config(interval),
                "aggs": {
                    "by_severity": {
                        "terms": {"field": "level", "size": len(SEVERITY_LEVELS)}
                    }
                },
            },
        },
    }


async def get_log_summary(params: AnalyticsFilterParams) -> LogSummaryResponse:
    es = get_es()
    body = build_summary_query(params)
    response = await es.search(index=LOG_INDEX_NAME, body=body)

    total_logs = _extract_total_hits(response)
    aggs = response.get("aggregations", {})

    by_severity = _extract_severity_counts(aggs.get("by_severity"))
    by_service = {
        str(bucket["key"]): int(bucket.get("doc_count", 0))
        for bucket in aggs.get("by_service", {}).get("buckets", [])
    }

    error_count = by_severity["ERROR"]
    critical_count = by_severity["CRITICAL"]

    logger.info(
        "Log summary analytics completed",
        extra={"total_logs": total_logs, "error_count": error_count},
    )

    return LogSummaryResponse(
        total_logs=total_logs,
        error_count=error_count,
        critical_count=critical_count,
        error_rate=_safe_rate(error_count + critical_count, total_logs),
        by_severity=by_severity,
        by_service=by_service,
        filters=_to_applied_filters(params),
    )


async def get_log_timeseries(params: TimeSeriesParams) -> TimeSeriesResponse:
    es = get_es()
    interval = normalize_interval(params.interval)
    body = build_timeseries_query(params)
    response = await es.search(index=LOG_INDEX_NAME, body=body)

    total_logs = _extract_total_hits(response)
    raw_buckets = (
        response.get("aggregations", {}).get("over_time", {}).get("buckets", [])
    )
    points = _parse_timeseries_buckets(raw_buckets)

    logger.info(
        "Time-series analytics completed",
        extra={"interval": interval, "total_logs": total_logs, "buckets": len(points)},
    )

    return TimeSeriesResponse(
        interval=interval,
        total_logs=total_logs,
        buckets=points,
        filters=_to_applied_filters(params),
    )


async def get_service_comparison(
    params: ServiceAnalyticsParams,
) -> ServiceComparisonResponse:
    es = get_es()
    body = build_service_comparison_query(params)
    response = await es.search(index=LOG_INDEX_NAME, body=body)

    total_logs = _extract_total_hits(response)
    raw_buckets = (
        response.get("aggregations", {}).get("by_service", {}).get("buckets", [])
    )

    services: list[ServiceStatsItem] = []
    for bucket in raw_buckets:
        service_total = int(bucket.get("doc_count", 0))
        by_severity = _extract_severity_counts(bucket.get("by_severity"))
        error_count = by_severity["ERROR"]
        critical_count = by_severity["CRITICAL"]
        services.append(
            ServiceStatsItem(
                service=str(bucket["key"]),
                total_logs=service_total,
                error_count=error_count,
                critical_count=critical_count,
                error_rate=_safe_rate(error_count + critical_count, service_total),
                share_of_total=_safe_rate(service_total, total_logs),
                by_severity=by_severity,
            )
        )

    top_error_services = sorted(
        services,
        key=lambda item: (
            item.error_count + item.critical_count,
            item.critical_count,
            item.total_logs,
        ),
        reverse=True,
    )[: params.top_n]

    logger.info(
        "Service comparison analytics completed",
        extra={"total_logs": total_logs, "service_count": len(services)},
    )

    return ServiceComparisonResponse(
        total_logs=total_logs,
        services=services,
        top_error_services=top_error_services,
        filters=_to_applied_filters(params),
    )


async def get_service_detail(
    service: str,
    params: TimeSeriesParams,
) -> ServiceDetailResponse:
    scoped_params = params.model_copy(update={"service": service})
    es = get_es()
    interval = normalize_interval(scoped_params.interval)
    body = build_service_detail_query(scoped_params)
    response = await es.search(index=LOG_INDEX_NAME, body=body)

    total_logs = _extract_total_hits(response)
    aggs = response.get("aggregations", {})
    by_severity = _extract_severity_counts(aggs.get("by_severity"))
    error_count = by_severity["ERROR"]
    critical_count = by_severity["CRITICAL"]
    points = _parse_timeseries_buckets(
        aggs.get("over_time", {}).get("buckets", [])
    )

    logger.info(
        "Service detail analytics completed",
        extra={"service": service, "total_logs": total_logs, "interval": interval},
    )

    return ServiceDetailResponse(
        service=service,
        total_logs=total_logs,
        error_count=error_count,
        critical_count=critical_count,
        error_rate=_safe_rate(error_count + critical_count, total_logs),
        by_severity=by_severity,
        interval=interval,
        timeseries=points,
        filters=_to_applied_filters(scoped_params),
    )