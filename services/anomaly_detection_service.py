import hashlib
import math
import statistics
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from typing import Any

from elasticsearch.exceptions import (
    ApiError,
    ConnectionError as ESConnectionError,
    NotFoundError,
    TransportError,
)

from config import settings
from db.es import get_es
from db.index import ANOMALY_INDEX_NAME, LOG_INDEX_NAME
from logger import get_logger
from schemas.anomaly_schema import (
    SEVERITY_RANK,
    AnomalyDetectionRequest,
    AnomalyDetectionResponse,
    AnomalyQueryParams,
    AnomalyQueryResponse,
    AnomalyRecord,
    AnomalySeverity,
    AnomalyType,
    BaselineMethod,
)

logger = get_logger(__name__)

MAX_RESULT_WINDOW = 10_000
MAD_SCALE_FACTOR = 1.4826  # Scales MAD to match standard deviation for normal data
EPSILON = 1e-6


@dataclass
class WindowBucket:
    """Aggregated log counts for a single time window."""

    timestamp: datetime
    total: int = 0
    level_counts: dict[str, int] = field(default_factory=dict)

    @property
    def error_count(self) -> int:
        return self.level_counts.get("ERROR", 0)

    @property
    def critical_count(self) -> int:
        return self.level_counts.get("CRITICAL", 0)

    @property
    def error_rate(self) -> float:
        return self.error_count / self.total if self.total > 0 else 0.0

    def severity_distribution(self) -> dict[str, float]:
        if self.total == 0:
            return {}
        return {level: count / self.total for level, count in self.level_counts.items()}


@dataclass
class BaselineStats:
    """Center and spread calculated from historical windows."""

    center: float
    spread: float
    sample_count: int


@dataclass
class DetectionCandidate:
    """A single anomaly detected for a (service, environment) window."""

    anomaly_type: AnomalyType
    severity: AnomalySeverity
    service: str
    environment: str
    window_start: datetime
    window_end: datetime
    window_minutes: int
    metrics: dict[str, Any]
    description: str


def compute_baseline(values: list[float], method: BaselineMethod = "mean_std") -> BaselineStats:
    """
    Compute baseline center and spread using either mean/std or median/MAD.
    """
    n = len(values)
    if n == 0:
        return BaselineStats(center=0.0, spread=0.0, sample_count=0)

    if method == "median_mad":
        med = float(statistics.median(values))
        abs_devs = [abs(v - med) for v in values]
        mad = float(statistics.median(abs_devs))
        return BaselineStats(center=med, spread=MAD_SCALE_FACTOR * mad, sample_count=n)

    mean = float(statistics.mean(values))
    std = float(statistics.pstdev(values)) if n > 1 else 0.0
    return BaselineStats(center=mean, spread=std, sample_count=n)


def compute_deviation_score(current: float, baseline: BaselineStats) -> float:
    """
    Calculate signed deviation score relative to baseline.
    Handles zero-spread baselines safely to avoid division by zero.
    """
    diff = current - baseline.center
    if baseline.spread > EPSILON:
        return diff / baseline.spread

    if abs(diff) <= EPSILON:
        return 0.0

    # Zero variance in baseline: express change relative to center (or absolute diff if center == 0)
    scale = max(abs(baseline.center), 1.0)
    return (diff / scale) * 10.0


def classify_severity(anomaly_type: AnomalyType, score: float, threshold: float) -> AnomalySeverity:
    """
    Assign a severity level based on anomaly type and how far it exceeds the threshold.
    """
    ratio = abs(score) / max(threshold, EPSILON)

    if anomaly_type == "CRITICAL_SPIKE":
        if ratio >= 2.0:
            return "CRITICAL"
        if ratio >= 1.3:
            return "HIGH"
        return "MEDIUM"

    if anomaly_type == "ERROR_SPIKE":
        if ratio >= 2.5:
            return "CRITICAL"
        if ratio >= 1.75:
            return "HIGH"
        if ratio >= 1.25:
            return "MEDIUM"
        return "LOW"

    if ratio >= 3.0:
        return "CRITICAL"
    if ratio >= 2.0:
        return "HIGH"
    if ratio >= 1.3:
        return "MEDIUM"
    return "LOW"


def _compute_baseline_distribution(history: list[WindowBucket]) -> dict[str, float]:
    level_totals: dict[str, int] = {}
    grand_total = 0

    for bucket in history:
        grand_total += bucket.total
        for level, count in bucket.level_counts.items():
            level_totals[level] = level_totals.get(level, 0) + count

    if grand_total == 0:
        return {}

    return {level: count / grand_total for level, count in level_totals.items()}


def evaluate_anomalies(
    service: str,
    environment: str,
    current: WindowBucket,
    history: list[WindowBucket],
    window_start: datetime,
    window_end: datetime,
    window_minutes: int,
    *,
    baseline_method: BaselineMethod | None = None,
    sensitivity: float | None = None,
    min_baseline_windows: int | None = None,
    min_log_volume: int | None = None,
    volume_spike_threshold: float | None = None,
    volume_drop_threshold: float | None = None,
    error_spike_threshold: float | None = None,
    critical_min_count: int | None = None,
    severity_shift_threshold: float | None = None,
) -> list[DetectionCandidate]:
    """
    Compare a current time window against historical windows and return detected anomalies.
    """
    method = baseline_method or settings.ANOMALY_BASELINE_METHOD
    sens = sensitivity if sensitivity is not None else settings.ANOMALY_SENSITIVITY
    min_windows = (
        min_baseline_windows
        if min_baseline_windows is not None
        else settings.ANOMALY_MIN_BASELINE_WINDOWS
    )
    min_vol = min_log_volume if min_log_volume is not None else settings.ANOMALY_MIN_LOG_VOLUME

    spike_thr = (
        volume_spike_threshold
        if volume_spike_threshold is not None
        else settings.ANOMALY_VOLUME_SPIKE_THRESHOLD
    ) / sens
    drop_thr = (
        volume_drop_threshold
        if volume_drop_threshold is not None
        else settings.ANOMALY_VOLUME_DROP_THRESHOLD
    ) / sens
    err_thr = (
        error_spike_threshold
        if error_spike_threshold is not None
        else settings.ANOMALY_ERROR_SPIKE_THRESHOLD
    ) / sens
    crit_min = (
        critical_min_count
        if critical_min_count is not None
        else settings.ANOMALY_CRITICAL_MIN_COUNT
    )
    shift_thr = (
        severity_shift_threshold
        if severity_shift_threshold is not None
        else settings.ANOMALY_SEVERITY_SHIFT_THRESHOLD
    ) / sens

    if len(history) < min_windows:
        return []

    candidates: list[DetectionCandidate] = []

    # 1. Log Volume Baseline & Spike/Drop Detection
    volume_baseline = compute_baseline([float(b.total) for b in history], method=method)
    vol_score = compute_deviation_score(float(current.total), volume_baseline)

    if current.total >= min_vol and vol_score >= spike_thr:
        severity = classify_severity("VOLUME_SPIKE", vol_score, spike_thr)
        candidates.append(
            DetectionCandidate(
                anomaly_type="VOLUME_SPIKE",
                severity=severity,
                service=service,
                environment=environment,
                window_start=window_start,
                window_end=window_end,
                window_minutes=window_minutes,
                metrics={
                    "current_volume": current.total,
                    "baseline_center": round(volume_baseline.center, 2),
                    "baseline_spread": round(volume_baseline.spread, 2),
                    "deviation_score": round(vol_score, 2),
                    "threshold": round(spike_thr, 2),
                    "baseline_windows": volume_baseline.sample_count,
                },
                description=(
                    f"Log volume spike on {service} ({environment}): "
                    f"{current.total} logs vs baseline {volume_baseline.center:.1f} "
                    f"(score={vol_score:.2f})"
                ),
            )
        )
    elif volume_baseline.center >= min_vol and vol_score <= -drop_thr:
        severity = classify_severity("VOLUME_DROP", vol_score, drop_thr)
        candidates.append(
            DetectionCandidate(
                anomaly_type="VOLUME_DROP",
                severity=severity,
                service=service,
                environment=environment,
                window_start=window_start,
                window_end=window_end,
                window_minutes=window_minutes,
                metrics={
                    "current_volume": current.total,
                    "baseline_center": round(volume_baseline.center, 2),
                    "baseline_spread": round(volume_baseline.spread, 2),
                    "deviation_score": round(vol_score, 2),
                    "threshold": round(-drop_thr, 2),
                    "baseline_windows": volume_baseline.sample_count,
                },
                description=(
                    f"Log volume drop on {service} ({environment}): "
                    f"{current.total} logs vs baseline {volume_baseline.center:.1f} "
                    f"(score={vol_score:.2f})"
                ),
            )
        )

    # 2. ERROR Spike Detection (rate + count guard)
    error_rate_baseline = compute_baseline([b.error_rate for b in history], method=method)
    err_score = compute_deviation_score(current.error_rate, error_rate_baseline)

    if current.error_count >= 2 and current.total >= min_vol and err_score >= err_thr:
        severity = classify_severity("ERROR_SPIKE", err_score, err_thr)
        candidates.append(
            DetectionCandidate(
                anomaly_type="ERROR_SPIKE",
                severity=severity,
                service=service,
                environment=environment,
                window_start=window_start,
                window_end=window_end,
                window_minutes=window_minutes,
                metrics={
                    "current_error_count": current.error_count,
                    "current_error_rate": round(current.error_rate, 4),
                    "baseline_error_rate": round(error_rate_baseline.center, 4),
                    "baseline_spread": round(error_rate_baseline.spread, 4),
                    "deviation_score": round(err_score, 2),
                    "threshold": round(err_thr, 2),
                    "current_volume": current.total,
                },
                description=(
                    f"ERROR log spike on {service} ({environment}): "
                    f"{current.error_count}/{current.total} ({current.error_rate:.1%}) "
                    f"vs baseline {error_rate_baseline.center:.1%} (score={err_score:.2f})"
                ),
            )
        )

    # 3. CRITICAL Spike Detection
    crit_baseline = compute_baseline([float(b.critical_count) for b in history], method=method)
    crit_score = compute_deviation_score(float(current.critical_count), crit_baseline)

    if current.critical_count >= crit_min and crit_score >= err_thr:
        severity = classify_severity("CRITICAL_SPIKE", crit_score, err_thr)
        candidates.append(
            DetectionCandidate(
                anomaly_type="CRITICAL_SPIKE",
                severity=severity,
                service=service,
                environment=environment,
                window_start=window_start,
                window_end=window_end,
                window_minutes=window_minutes,
                metrics={
                    "current_critical_count": current.critical_count,
                    "baseline_center": round(crit_baseline.center, 2),
                    "baseline_spread": round(crit_baseline.spread, 2),
                    "deviation_score": round(crit_score, 2),
                    "threshold": round(err_thr, 2),
                },
                description=(
                    f"CRITICAL log spike on {service} ({environment}): "
                    f"{current.critical_count} logs vs baseline {crit_baseline.center:.1f} "
                    f"(score={crit_score:.2f})"
                ),
            )
        )

    # 4. Severity Distribution Shift Detection
    if current.total >= min_vol and volume_baseline.center >= min_vol:
        baseline_dist = _compute_baseline_distribution(history)
        current_dist = current.severity_distribution()
        all_levels = set(baseline_dist) | set(current_dist)

        if all_levels:
            deltas = {
                lvl: round(current_dist.get(lvl, 0.0) - baseline_dist.get(lvl, 0.0), 4)
                for lvl in all_levels
            }
            max_level = max(deltas, key=lambda lvl: abs(deltas[lvl]))
            max_delta = abs(deltas[max_level])

            if max_delta >= shift_thr:
                severity = classify_severity("SEVERITY_SHIFT", max_delta, shift_thr)
                candidates.append(
                    DetectionCandidate(
                        anomaly_type="SEVERITY_SHIFT",
                        severity=severity,
                        service=service,
                        environment=environment,
                        window_start=window_start,
                        window_end=window_end,
                        window_minutes=window_minutes,
                        metrics={
                            "max_shift_level": max_level,
                            "max_shift_delta": round(deltas[max_level], 4),
                            "threshold": round(shift_thr, 4),
                            "current_distribution": {
                                k: round(v, 4) for k, v in current_dist.items()
                            },
                            "baseline_distribution": {
                                k: round(v, 4) for k, v in baseline_dist.items()
                            },
                        },
                        description=(
                            f"Severity distribution shift on {service} ({environment}): "
                            f"{max_level} changed by {deltas[max_level]:+.1%}"
                        ),
                    )
                )

    return candidates


def generate_anomaly_id(
    service: str,
    environment: str,
    anomaly_type: AnomalyType,
    window_start: datetime,
) -> str:
    """
    Generate a deterministic ID for a newly opened anomaly record.
    """
    raw = f"{service}:{environment}:{anomaly_type}:{window_start.astimezone(timezone.utc).isoformat()}"
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()


def _align_window_end(reference_time: datetime, window_minutes: int) -> datetime:
    ts = int(reference_time.astimezone(timezone.utc).timestamp())
    window_sec = window_minutes * 60
    aligned = ts - (ts % window_sec)
    return datetime.fromtimestamp(aligned, tz=timezone.utc)


def build_activity_aggregation_query(
    history_start: datetime,
    window_end: datetime,
    window_minutes: int,
    service: str | None = None,
    environment: str | None = None,
) -> dict:
    """
    Build an Elasticsearch aggregation query returning per-(service, environment)
    time-window buckets and severity counts.
    """
    filters: list[dict] = [
        {
            "range": {
                "timestamp": {
                    "gte": history_start.isoformat(),
                    "lt": window_end.isoformat(),
                }
            }
        }
    ]
    if service:
        filters.append({"term": {"service": service}})
    if environment:
        filters.append({"term": {"environment": environment}})

    return {
        "size": 0,
        "query": {"bool": {"filter": filters}},
        "aggs": {
            "services": {
                "terms": {"field": "service", "size": 500},
                "aggs": {
                    "environments": {
                        "terms": {"field": "environment", "size": 20},
                        "aggs": {
                            "windows": {
                                "date_histogram": {
                                    "field": "timestamp",
                                    "fixed_interval": f"{window_minutes}m",
                                    "min_doc_count": 0,
                                    "extended_bounds": {
                                        "min": history_start.isoformat(),
                                        "max": (
                                            window_end - timedelta(minutes=window_minutes)
                                        ).isoformat(),
                                    },
                                },
                                "aggs": {
                                    "levels": {
                                        "terms": {"field": "level", "size": 10}
                                    }
                                },
                            }
                        },
                    }
                },
            }
        },
    }


def _parse_window_buckets(raw_buckets: list[dict]) -> list[WindowBucket]:
    parsed: list[WindowBucket] = []
    for bucket in raw_buckets:
        key_str = bucket.get("key_as_string")
        if key_str:
            ts = datetime.fromisoformat(key_str.replace("Z", "+00:00"))
        else:
            ts = datetime.fromtimestamp(bucket["key"] / 1000.0, tz=timezone.utc)

        level_counts = {
            lvl["key"]: int(lvl["doc_count"])
            for lvl in bucket.get("levels", {}).get("buckets", [])
        }
        parsed.append(
            WindowBucket(
                timestamp=ts.astimezone(timezone.utc),
                total=int(bucket.get("doc_count", 0)),
                level_counts=level_counts,
            )
        )
    return parsed


async def upsert_anomaly(
    candidate: DetectionCandidate,
    cooldown_minutes: int | None = None,
) -> tuple[AnomalyRecord, bool]:
    """
    Persist a detected anomaly while avoiding duplicate records for ongoing issues.

    Returns (record, created) where created is True for a new record and False if updated.
    """
    cooldown = (
        cooldown_minutes
        if cooldown_minutes is not None
        else settings.ANOMALY_DEDUP_COOLDOWN_MINUTES
    )
    es = get_es()
    cutoff = candidate.window_end - timedelta(minutes=cooldown)

    search_resp = await es.search(
        index=ANOMALY_INDEX_NAME,
        body={
            "size": 1,
            "query": {
                "bool": {
                    "filter": [
                        {"term": {"service": candidate.service}},
                        {"term": {"environment": candidate.environment}},
                        {"term": {"anomaly_type": candidate.anomaly_type}},
                        {"term": {"status": "ACTIVE"}},
                        {"range": {"last_detected": {"gte": cutoff.isoformat()}}},
                    ]
                }
            },
            "sort": [{"last_detected": {"order": "desc"}}],
        },
    )

    hits = search_resp.get("hits", {}).get("hits", [])
    if hits:
        existing_hit = hits[0]
        existing = AnomalyRecord(**existing_hit["_source"])

        new_severity = (
            candidate.severity
            if SEVERITY_RANK[candidate.severity] > SEVERITY_RANK[existing.severity]
            else existing.severity
        )
        new_last_detected = max(existing.last_detected, candidate.window_end)
        is_same_window = candidate.window_end <= existing.window_end
        new_count = (
            existing.occurrence_count if is_same_window else existing.occurrence_count + 1
        )

        updated = existing.model_copy(
            update={
                "severity": new_severity,
                "severity_rank": SEVERITY_RANK[new_severity],
                "last_detected": new_last_detected,
                "window_start": candidate.window_start,
                "window_end": max(existing.window_end, candidate.window_end),
                "occurrence_count": new_count,
                "metrics": candidate.metrics,
                "description": candidate.description,
            }
        )

        await es.index(
            index=ANOMALY_INDEX_NAME,
            id=updated.anomaly_id,
            body=updated.model_dump(mode="json"),
        )
        return updated, False

    anomaly_id = generate_anomaly_id(
        candidate.service,
        candidate.environment,
        candidate.anomaly_type,
        candidate.window_start,
    )
    record = AnomalyRecord(
        anomaly_id=anomaly_id,
        anomaly_type=candidate.anomaly_type,
        severity=candidate.severity,
        severity_rank=SEVERITY_RANK[candidate.severity],
        status="ACTIVE",
        service=candidate.service,
        environment=candidate.environment,
        affected_services=[candidate.service],
        first_detected=candidate.window_end,
        last_detected=candidate.window_end,
        occurrence_count=1,
        window_start=candidate.window_start,
        window_end=candidate.window_end,
        window_minutes=candidate.window_minutes,
        metrics=candidate.metrics,
        description=candidate.description,
    )

    await es.index(
        index=ANOMALY_INDEX_NAME,
        id=record.anomaly_id,
        body=record.model_dump(mode="json"),
    )
    return record, True


async def run_anomaly_detection(
    request: AnomalyDetectionRequest | None = None,
) -> AnomalyDetectionResponse:
    """
    Analyze log activity across services and environments, detect anomalies,
    and persist them in Elasticsearch. Handles ES failures gracefully.
    """
    req = request or AnomalyDetectionRequest()
    window_minutes = req.window_minutes or settings.ANOMALY_WINDOW_MINUTES
    baseline_windows = req.baseline_windows or settings.ANOMALY_BASELINE_WINDOWS
    baseline_method: BaselineMethod = req.baseline_method or settings.ANOMALY_BASELINE_METHOD
    sensitivity = req.sensitivity if req.sensitivity is not None else settings.ANOMALY_SENSITIVITY

    ref_time = req.reference_time or datetime.now(timezone.utc)
    window_end = _align_window_end(ref_time, window_minutes)
    window_start = window_end - timedelta(minutes=window_minutes)
    history_start = window_start - timedelta(minutes=window_minutes * baseline_windows)

    empty_response = AnomalyDetectionResponse(
        window_start=window_start,
        window_end=window_end,
        window_minutes=window_minutes,
        baseline_windows=baseline_windows,
        baseline_method=baseline_method,
        services_evaluated=0,
        anomalies_detected=0,
        anomalies_created=0,
        anomalies_updated=0,
    )

    try:
        es = get_es()
        query = build_activity_aggregation_query(
            history_start=history_start,
            window_end=window_end,
            window_minutes=window_minutes,
            service=req.service,
            environment=req.environment,
        )
        response = await es.search(index=LOG_INDEX_NAME, body=query)
    except (ESConnectionError, ApiError, TransportError) as exc:
        logger.exception("Elasticsearch failed during anomaly activity aggregation")
        empty_response.errors.append(f"Elasticsearch query failed: {exc}")
        return empty_response
    except Exception as exc:
        logger.exception("Unexpected error during anomaly activity aggregation")
        empty_response.errors.append(f"Unexpected aggregation error: {exc}")
        return empty_response

    services_evaluated = 0
    detected_records: list[AnomalyRecord] = []
    created_count = 0
    updated_count = 0
    errors: list[str] = []

    service_buckets = response.get("aggregations", {}).get("services", {}).get("buckets", [])
    for svc_bucket in service_buckets:
        svc_name = svc_bucket["key"]
        for env_bucket in svc_bucket.get("environments", {}).get("buckets", []):
            env_name = env_bucket["key"]
            services_evaluated += 1

            raw_windows = env_bucket.get("windows", {}).get("buckets", [])
            buckets = _parse_window_buckets(raw_windows)
            if len(buckets) < 2:
                continue

            current_bucket = buckets[-1]
            history_buckets = buckets[:-1]

            candidates = evaluate_anomalies(
                service=svc_name,
                environment=env_name,
                current=current_bucket,
                history=history_buckets,
                window_start=window_start,
                window_end=window_end,
                window_minutes=window_minutes,
                baseline_method=baseline_method,
                sensitivity=sensitivity,
            )

            for candidate in candidates:
                try:
                    record, created = await upsert_anomaly(candidate)
                    detected_records.append(record)
                    if created:
                        created_count += 1
                    else:
                        updated_count += 1
                except (ESConnectionError, ApiError, TransportError) as exc:
                    logger.exception(
                        "Failed to persist anomaly",
                        extra={
                            "service": svc_name,
                            "environment": env_name,
                            "anomaly_type": candidate.anomaly_type,
                        },
                    )
                    errors.append(
                        f"Failed to persist {candidate.anomaly_type} for "
                        f"{svc_name}/{env_name}: {exc}"
                    )

    logger.info(
        "Anomaly detection completed",
        extra={
            "services_evaluated": services_evaluated,
            "anomalies_detected": len(detected_records),
            "anomalies_created": created_count,
            "anomalies_updated": updated_count,
            "error_count": len(errors),
        },
    )

    return AnomalyDetectionResponse(
        window_start=window_start,
        window_end=window_end,
        window_minutes=window_minutes,
        baseline_windows=baseline_windows,
        baseline_method=baseline_method,
        services_evaluated=services_evaluated,
        anomalies_detected=len(detected_records),
        anomalies_created=created_count,
        anomalies_updated=updated_count,
        anomalies=detected_records,
        errors=errors,
    )


def build_anomaly_query(params: AnomalyQueryParams) -> dict:
    """
    Build an Elasticsearch query body from validated AnomalyQueryParams.
    """
    filters: list[dict] = []

    if params.service:
        filters.append({"term": {"service": params.service}})
    if params.environment:
        filters.append({"term": {"environment": params.environment}})
    if params.severity:
        filters.append({"term": {"severity": params.severity}})
    if params.anomaly_type:
        filters.append({"term": {"anomaly_type": params.anomaly_type}})
    if params.status:
        filters.append({"term": {"status": params.status}})

    if params.start_time or params.end_time:
        time_range: dict[str, str] = {}
        if params.start_time:
            time_range["gte"] = params.start_time.isoformat()
        if params.end_time:
            time_range["lte"] = params.end_time.isoformat()
        filters.append({"range": {"last_detected": time_range}})

    query = {"bool": {"filter": filters}} if filters else {"match_all": {}}
    offset = (params.page - 1) * params.page_size

    return {
        "query": query,
        "from": offset,
        "size": params.page_size,
        "sort": [
            {params.sort_by: {"order": params.sort_order}},
            {"anomaly_id": {"order": "asc"}},
        ],
        "track_total_hits": True,
    }


async def query_anomalies(params: AnomalyQueryParams) -> AnomalyQueryResponse:
    """
    Search and retrieve paginated anomaly records from Elasticsearch.
    """
    offset = (params.page - 1) * params.page_size
    if offset + params.page_size > MAX_RESULT_WINDOW:
        raise ValueError(
            f"Requested window exceeds Elasticsearch max_result_window ({MAX_RESULT_WINDOW})"
        )

    es = get_es()
    body = build_anomaly_query(params)

    response = await es.search(index=ANOMALY_INDEX_NAME, body=body)

    hits_obj = response.get("hits", {})
    total_raw = hits_obj.get("total", 0)
    total = total_raw.get("value", 0) if isinstance(total_raw, dict) else int(total_raw)

    items = [
        AnomalyRecord(**hit["_source"])
        for hit in hits_obj.get("hits", [])
        if "_source" in hit
    ]

    total_pages = math.ceil(total / params.page_size) if total > 0 else 0

    logger.info(
        "Anomaly query completed",
        extra={
            "total": total,
            "returned": len(items),
            "page": params.page,
            "page_size": params.page_size,
            "sort_by": params.sort_by,
            "sort_order": params.sort_order,
        },
    )

    return AnomalyQueryResponse(
        items=items,
        total=total,
        page=params.page,
        page_size=params.page_size,
        total_pages=total_pages,
    )


async def get_anomaly_by_id(anomaly_id: str) -> AnomalyRecord | None:
    """
    Retrieve a single anomaly record by ID, or None if not found.
    """
    es = get_es()

    try:
        response = await es.get(index=ANOMALY_INDEX_NAME, id=anomaly_id)
    except NotFoundError:
        logger.info("Anomaly not found", extra={"anomaly_id": anomaly_id})
        return None

    source = response.get("_source")
    if not source:
        return None

    return AnomalyRecord(**source)