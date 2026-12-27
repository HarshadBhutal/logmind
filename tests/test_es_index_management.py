from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from elasticsearch.exceptions import ConnectionError as ESConnectionError

from config import settings
from db.index import (
    ensure_ilm_policy,
    ensure_index_with_alias,
    initialize_indices,
)
from db.index_config import (
    build_ilm_policy,
    build_index_template,
    get_index_specs,
)


def _mock_es() -> MagicMock:
    es = MagicMock()
    es.ilm = MagicMock()
    es.ilm.put_lifecycle = AsyncMock()
    es.indices = MagicMock()
    es.indices.put_index_template = AsyncMock()
    es.indices.exists_alias = AsyncMock(return_value=False)
    es.indices.exists = AsyncMock(return_value=False)
    es.indices.put_alias = AsyncMock()
    es.indices.create = AsyncMock()
    return es


def test_index_specs_use_strict_mappings():
    specs = get_index_specs()
    assert {s.name for s in specs} == {"logs", "error_patterns", "anomalies"}
    for spec in specs:
        assert spec.mappings["dynamic"] == "strict"


def test_ilm_policy_contains_rollover_and_delete_for_logs():
    logs_spec = next(s for s in get_index_specs() if s.name == "logs")
    policy = build_ilm_policy(logs_spec)
    assert "rollover" in policy["policy"]["phases"]["hot"]["actions"]
    assert (
        policy["policy"]["phases"]["delete"]["min_age"]
        == f"{settings.ES_LOGS_RETENTION_DAYS}d"
    )


def test_index_template_includes_pattern_and_lifecycle():
    logs_spec = next(s for s in get_index_specs() if s.name == "logs")
    template = build_index_template(logs_spec)
    assert template["index_patterns"] == [logs_spec.index_pattern]
    assert template["template"]["mappings"]["dynamic"] == "strict"


@pytest.mark.asyncio
async def test_ensure_index_creates_backing_index_with_alias():
    es = _mock_es()
    spec = next(s for s in get_index_specs() if s.name == "logs")

    status = await ensure_index_with_alias(es, spec)

    assert status == "created"
    es.indices.create.assert_awaited_once()
    call_kwargs = es.indices.create.call_args.kwargs
    assert call_kwargs["index"] == spec.initial_index
    assert call_kwargs["body"]["aliases"] == {spec.alias: {"is_write_index": True}}


@pytest.mark.asyncio
async def test_ensure_index_skips_when_alias_exists():
    es = _mock_es()
    es.indices.exists_alias.return_value = True
    spec = next(s for s in get_index_specs() if s.name == "logs")

    status = await ensure_index_with_alias(es, spec)

    assert status == "alias_exists"
    es.indices.create.assert_not_awaited()


@pytest.mark.asyncio
async def test_ensure_index_skips_legacy_concrete_index():
    es = _mock_es()
    es.indices.exists_alias.return_value = False
    es.indices.exists.return_value = True
    spec = next(s for s in get_index_specs() if s.name == "logs")

    status = await ensure_index_with_alias(es, spec)

    assert status == "legacy_index_exists"
    es.indices.create.assert_not_awaited()


@pytest.mark.asyncio
async def test_ensure_ilm_policy_respects_disabled_flag():
    es = _mock_es()
    spec = next(s for s in get_index_specs() if s.name == "logs")

    with patch.object(settings, "ES_ILM_ENABLED", False):
        await ensure_ilm_policy(es, spec)

    es.ilm.put_lifecycle.assert_not_awaited()


@pytest.mark.asyncio
async def test_initialize_indices_propagates_es_connection_error():
    es = _mock_es()
    es.ilm.put_lifecycle.side_effect = ESConnectionError("connection refused")

    with pytest.raises(ESConnectionError):
        await initialize_indices(es)