from __future__ import annotations

import importlib.util
import json
from pathlib import Path
import tempfile

import pytest


def _load_exporter_module():
    path = Path(__file__).resolve().parents[1] / "site" / "scripts" / "export-production-preview-data.py"
    spec = importlib.util.spec_from_file_location("export_production_preview_data", path)
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _load_kaggle_builder_module():
    path = Path(__file__).resolve().parents[1] / "kaggle" / "StaticSiteBuilder" / "static_site_builder.py"
    spec = importlib.util.spec_from_file_location("static_site_builder_compact_related", path)
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_parse_gemma_json_object_accepts_duplicated_structured_parts() -> None:
    exporter = _load_exporter_module()
    parsed = exporter.parse_gemma_json_object(
        '{"ranked":[{"event_id":1,"llm_semantic_score":0.9,"similarity_class":"same","confidence":0.8,"reject":false}]}\n'
        '{"ranked":[{"event_id":2,"llm_semantic_score":0.1,"similarity_class":"no","confidence":0.7,"reject":true}]}'
    )
    assert parsed["ranked"][0]["event_id"] == 1


def test_parse_gemma_json_object_rescues_truncated_complete_items_only() -> None:
    exporter = _load_exporter_module()
    parsed = exporter.parse_gemma_json_object(
        '{"ranked":['
        '{"event_id":1,"llm_semantic_score":0.91,"reject":false},'
        '{"event_id":2,"llm_semantic_score":0.42,"reject":true},'
        '{"event_id":3,"llm_semantic_score":'
    )
    assert parsed == {
        "ranked": [
            {"event_id": 1, "llm_semantic_score": 0.91, "reject": False},
            {"event_id": 2, "llm_semantic_score": 0.42, "reject": True},
        ]
    }


def test_build_gemma_related_audit_prompt_is_compact_and_xml_escaped() -> None:
    exporter = _load_exporter_module()
    anchor = {
        "id": 10,
        "title": "A < B",
        "event_type": "лекция",
        "summary": "Про город & людей",
        "venue_name": "Сигнал",
        "city": "Калининград",
        "start_date": "2026-12-01",
        "end_date": "2026-12-30",
        "start_time": "11:00",
    }
    candidate = {
        "id": 11,
        "title": "Похожее",
        "event_type": "лекция",
        "summary": "Фотосессия без Деда Мороза",
        "venue_name": "Сигнал",
        "city": "Калининград",
        "start_date": "2026-12-02",
        "end_date": "2026-12-02",
        "start_time": "14:00 < 15:00",
    }
    prompt = exporter.build_gemma_related_audit_prompt(
        anchor=anchor,
        candidates=[candidate],
        fact_max_chars=80,
    )
    assert '<candidate id="11">' in prompt
    assert "A &lt; B" in prompt
    assert "Про город &amp; людей" in prompt
    assert "similarity_class" in prompt
    assert "confidence" in prompt
    assert "reason_codes" not in prompt
    assert "2026-12-30" in prompt
    assert "11:00" in prompt
    assert "14:00 &lt; 15:00" in prompt
    assert "Фотосессия без Деда Мороза" in prompt
    assert len(prompt) < 2100


def test_city_level_fallback_is_not_exported_as_a_venue() -> None:
    exporter = _load_exporter_module()

    assert exporter.drop_city_only_venue("Янтарный", "Янтарный") is None
    assert exporter.drop_city_only_venue("  янтарный  ", "Янтарный") is None
    assert exporter.drop_city_only_venue("Площадь Мастеров", "Янтарный") == "Площадь Мастеров"


def _related_event(event_id: int, title: str, *, day: int) -> dict:
    return {
        "id": event_id,
        "title": title,
        "start_date": f"2026-08-{day:02d}",
        "lifecycle_status": "active",
        "ticket": {},
        "other_date_ids": [],
    }


def test_pgvector_graph_reciprocity_links_equal_titles_without_merging() -> None:
    exporter = _load_exporter_module()
    events = [
        _related_event(4327, "Отдыха не знали, Из руин подняли", day=2),
        _related_event(5382, "🖼️ Выставка «Отдыха не знали, Из руин подняли»", day=4),
        _related_event(7000, "Другая выставка", day=8),
    ]
    chains = {
        "4327": [{
            "event_id": 7000,
            "related_score": 0.7,
            "vector_similarity": 0.76,
            "slot_type": "adjacent_discovery",
            "reason_codes": [],
            "retrieval_sources": ["supabase_pgvector"],
        }],
        "5382": [],
        "7000": [],
    }

    meta = exporter.apply_pgvector_graph_reciprocity(events, chains)

    assert any(item["event_id"] == 5382 for item in chains["4327"])
    assert any(item["event_id"] == 4327 for item in chains["5382"])
    assert meta["exact_title_pairs_missing"] == []
    assert meta["exact_title_links_added"] == 2


def test_pgvector_graph_reciprocity_restores_only_strong_reverse_edges() -> None:
    exporter = _load_exporter_module()
    events = [
        _related_event(1, "Первое", day=1),
        _related_event(2, "Второе", day=2),
        _related_event(3, "Третье", day=3),
    ]
    chains = {
        "1": [
            {
                "event_id": 2,
                "related_score": 0.9,
                "vector_similarity": 0.91,
                "slot_type": "pure_related",
                "reason_codes": [],
                "retrieval_sources": ["supabase_pgvector"],
            },
            {
                "event_id": 3,
                "related_score": 0.7,
                "vector_similarity": 0.79,
                "slot_type": "adjacent_discovery",
                "reason_codes": [],
                "retrieval_sources": ["supabase_pgvector"],
            },
        ],
        "2": [],
        "3": [],
    }

    exporter.apply_pgvector_graph_reciprocity(events, chains)

    assert any(item["event_id"] == 1 for item in chains["2"])
    # The weak pair is not mislabeled as a semantic reciprocal match. A dark
    # node may still be rescued as adjacent discovery, but never pure_related.
    weak_reverse = next((item for item in chains["3"] if item["event_id"] == 1), None)
    assert weak_reverse is None or weak_reverse["slot_type"] == "adjacent_discovery"


def test_pgvector_cache_is_invalidated_by_related_corpus_revision() -> None:
    exporter = _load_exporter_module()
    events = [
        _related_event(1, "Первое", day=1),
        _related_event(2, "Второе", day=2),
    ]
    calls: list[str] = []

    def fake_build(items, **kwargs):
        calls.append(kwargs.get("embedding_model"))
        chains = {
            "1": [{
                "event_id": 2,
                "related_score": 0.9,
                "vector_similarity": 0.9,
                "slot_type": "pure_related",
                "reason_codes": [],
                "retrieval_sources": ["supabase_pgvector"],
            }],
            "2": [],
        }
        meta_out = kwargs.get("graph_meta_out")
        if meta_out is not None:
            meta_out.update({"policy": "test", "event_count": len(items)})
        return chains

    exporter.build_pgvector_related_chain = fake_build
    with tempfile.TemporaryDirectory() as directory:
        cache_path = Path(directory) / "related.json"
        first = exporter.build_related(
            events,
            current_date="2026-07-20",
            related_mode="pgvector",
            cache_path=cache_path,
            related_corpus_revision="a" * 64,
        )
        second = exporter.build_related(
            events,
            current_date="2026-07-20",
            related_mode="pgvector",
            cache_path=cache_path,
            related_corpus_revision="a" * 64,
        )
        third = exporter.build_related(
            events,
            current_date="2026-07-20",
            related_mode="pgvector",
            cache_path=cache_path,
            related_corpus_revision="b" * 64,
        )

    assert first["cache"]["state"] == "miss_rebuilt"
    assert second["cache"]["state"] == "hit"
    assert third["cache"]["state"] == "miss_rebuilt"
    assert third["related_corpus_revision"] == "b" * 64
    assert calls == ["gemini-embedding-2", "gemini-embedding-2"]


def test_pgvector_release_gate_rejects_dark_or_underfilled_graph() -> None:
    exporter = _load_exporter_module()
    try:
        exporter.validate_pgvector_graph_release({
            "zero_incoming_rate": 0.1,
            "exact_title_pairs_missing": [[4327, 5382]],
            "underfilled_event_ids": [99],
        })
    except RuntimeError as exc:
        message = str(exc)
    else:
        raise AssertionError("unhealthy graph unexpectedly passed")
    assert "zero_incoming_rate" in message
    assert "exact_title_pairs_missing" in message
    assert "underfilled_event_ids" in message


def test_pgvector_release_gate_accepts_healthy_graph() -> None:
    exporter = _load_exporter_module()
    exporter.validate_pgvector_graph_release({
        "zero_incoming_rate": 0.0,
        "exact_title_pairs_missing": [],
        "underfilled_event_ids": [],
    })


class _RpcResponse:
    def __init__(self, body: bytes, *, declared_length: int | None = None):
        self.body = body
        self.headers = {}
        if declared_length is not None:
            self.headers["Content-Length"] = str(declared_length)

    def __enter__(self):
        return self

    def __exit__(self, *_args):
        return False

    def read(self, limit: int | None = None) -> bytes:
        return self.body if limit is None else self.body[:limit]


def _configure_personalization(monkeypatch) -> None:
    monkeypatch.setenv("PERSONALIZATION_SUPABASE_URL", "https://example.supabase.co")
    monkeypatch.setenv("PERSONALIZATION_SUPABASE_SECRET_KEY", "service-role-test")


def test_compact_rpc_rejects_oversized_body_before_json_decode(monkeypatch) -> None:
    exporter = _load_exporter_module()
    _configure_personalization(monkeypatch)
    body = b"[" + b" " * 2048
    monkeypatch.setattr(
        exporter.urllib.request,
        "urlopen",
        lambda *_args, **_kwargs: _RpcResponse(body),
    )

    with pytest.raises(RuntimeError, match="response exceeds 1024 bytes"):
        exporter.personalization_supabase_request(
            exporter.COMPACT_RELATED_RPC,
            {"p_anchor_event_id": 1},
            response_max_bytes=1024,
            expected_row_fields=exporter.COMPACT_RELATED_FIELDS,
        )


def test_compact_rpc_enforces_exact_narrow_projection(monkeypatch) -> None:
    exporter = _load_exporter_module()
    _configure_personalization(monkeypatch)
    wide = [{
        "event_id": 2,
        "vector_similarity": 0.9,
        "card_snapshot": {"unexpected": "egress"},
    }]
    monkeypatch.setattr(
        exporter.urllib.request,
        "urlopen",
        lambda *_args, **_kwargs: _RpcResponse(json.dumps(wide).encode()),
    )

    with pytest.raises(RuntimeError, match="violates compact projection"):
        exporter.personalization_supabase_request(
            exporter.COMPACT_RELATED_RPC,
            {"p_anchor_event_id": 1},
            response_max_bytes=4096,
            expected_row_fields=exporter.COMPACT_RELATED_FIELDS,
        )


def test_compact_rpc_enforces_aggregate_full_rebuild_ceiling(monkeypatch) -> None:
    exporter = _load_exporter_module()
    _configure_personalization(monkeypatch)
    row = [{"event_id": 2, "vector_similarity": 0.9}]
    body = json.dumps(row).encode() + b" " * 600
    monkeypatch.setattr(
        exporter.urllib.request,
        "urlopen",
        lambda *_args, **_kwargs: _RpcResponse(body),
    )
    metrics = {"request_count": 0, "row_count": 0, "response_bytes": 0}
    exporter.personalization_supabase_request(
        exporter.COMPACT_RELATED_RPC,
        {"p_anchor_event_id": 1},
        response_max_bytes=2048,
        total_response_max_bytes=1000,
        metrics=metrics,
        expected_row_fields=exporter.COMPACT_RELATED_FIELDS,
    )
    with pytest.raises(RuntimeError, match="compact response total .* exceeds 1000 bytes"):
        exporter.personalization_supabase_request(
            exporter.COMPACT_RELATED_RPC,
            {"p_anchor_event_id": 1},
            response_max_bytes=2048,
            total_response_max_bytes=1000,
            metrics=metrics,
            expected_row_fields=exporter.COMPACT_RELATED_FIELDS,
        )
    assert metrics["request_count"] == 2
    assert metrics["response_bytes"] == len(body) * 2


def test_compact_pgvector_graph_matches_legacy_candidate_shape(monkeypatch) -> None:
    exporter = _load_exporter_module()
    events = [
        _related_event(1, "Архитектура города", day=1),
        _related_event(2, "Городская архитектура", day=2),
        _related_event(3, "Камерный концерт", day=3),
    ]
    golden = {
        1: [(2, 0.94), (3, 0.61)],
        2: [(1, 0.94), (3, 0.60)],
        3: [(2, 0.60), (1, 0.59)],
    }

    def build_rows(*, legacy: bool):
        def fake_request(_name, payload, **_kwargs):
            anchor = int(payload["p_anchor_event_id"])
            rows = [
                {
                    "event_id": event_id,
                    "vector_similarity": similarity,
                }
                for event_id, similarity in golden[anchor]
            ]
            if legacy:
                for row in rows:
                    row.update({"anchor_event_id": anchor, "distance": 1 - row["vector_similarity"], "title": "wide", "card_snapshot": {}})
            return rows
        return fake_request

    monkeypatch.setattr(exporter, "personalization_supabase_request", build_rows(legacy=True))
    legacy_graph = exporter.build_pgvector_related_chain(events, current_date="2026-07-20")
    monkeypatch.setattr(exporter, "personalization_supabase_request", build_rows(legacy=False))
    compact_graph = exporter.build_pgvector_related_chain(events, current_date="2026-07-20")

    assert compact_graph == legacy_graph


def test_pgvector_cache_hit_makes_zero_related_rpc_calls_and_records_receipt(monkeypatch) -> None:
    exporter = _load_exporter_module()
    events = [
        _related_event(1, "Первое", day=1),
        _related_event(2, "Второе", day=2),
    ]
    calls: list[int] = []

    def fake_request(name, payload, **kwargs):
        assert name == exporter.COMPACT_RELATED_RPC
        anchor = int(payload["p_anchor_event_id"])
        calls.append(anchor)
        metrics = kwargs["metrics"]
        metrics["request_count"] += 1
        metrics["row_count"] += 1
        metrics["response_bytes"] += 72
        metrics["max_single_response_bytes"] = 72
        return [{
            "event_id": 2 if anchor == 1 else 1,
            "vector_similarity": 0.9,
        }]

    monkeypatch.setattr(exporter, "personalization_supabase_request", fake_request)
    with tempfile.TemporaryDirectory() as directory:
        cache_path = Path(directory) / "related.json"
        first = exporter.build_related(
            events,
            current_date="2026-07-20",
            related_mode="pgvector",
            cache_path=cache_path,
            related_corpus_revision="a" * 64,
        )
        first_calls = list(calls)
        calls.clear()
        second = exporter.build_related(
            events,
            current_date="2026-07-20",
            related_mode="pgvector",
            cache_path=cache_path,
            related_corpus_revision="a" * 64,
        )

    assert first_calls == [1, 2]
    assert first["retrieval_receipt"] == {
        "schema_version": "static_related_retrieval_receipt_v1",
        "rpc": exporter.COMPACT_RELATED_RPC,
        "projection": ["event_id", "vector_similarity"],
        "request_count": 2,
        "row_count": 2,
        "response_bytes": 144,
        "max_single_response_bytes": 72,
        "response_max_bytes": exporter.DEFAULT_RELATED_RESPONSE_MAX_BYTES,
        "total_response_max_bytes": None,
        "source": "compact_rpc",
    }
    assert calls == []
    assert second["cache"]["state"] == "hit"
    assert second["retrieval_receipt"]["request_count"] == 0
    assert second["retrieval_receipt"]["response_bytes"] == 0
    assert second["retrieval_receipt"]["source"] == "cache"

    # A previous scoped computation cannot certify full-catalog graph coverage.
    with tempfile.TemporaryDirectory() as directory:
        cache_path = Path(directory) / "related.json"
        exporter.build_related(events, current_date="2026-07-20", related_mode="pgvector",
                               cache_path=cache_path, related_corpus_revision="a" * 64)
        cached = json.loads(cache_path.read_text())
        cached["graph_reciprocity"] = {"policy": cached["graph_reciprocity"]["policy"]}
        cache_path.write_text(json.dumps(cached))
        calls.clear()
        full = exporter.build_related(events, current_date="2026-07-20", related_mode="pgvector",
                                      cache_path=cache_path, related_corpus_revision="a" * 64)
        assert calls == [1, 2]
        assert full["graph_reciprocity"]["event_count"] == 2


def test_pgvector_rejects_duplicate_anchor_fetch_before_rpc(monkeypatch) -> None:
    exporter = _load_exporter_module()
    calls = 0

    def fake_request(*_args, **_kwargs):
        nonlocal calls
        calls += 1
        return []

    monkeypatch.setattr(exporter, "personalization_supabase_request", fake_request)
    duplicate = _related_event(1, "Один", day=1)
    with pytest.raises(RuntimeError, match="unique anchor event ids"):
        exporter.build_pgvector_related_chain(
            [duplicate, dict(duplicate)], current_date="2026-07-20"
        )
    assert calls == 0


def test_compact_rpc_migration_is_service_role_only_and_narrow() -> None:
    root = Path(__file__).resolve().parents[1]
    migration = next(
        (root / "supabase" / "migrations").glob(
            "*_compact_static_related_candidates_v1.sql"
        )
    ).read_text(encoding="utf-8").lower()
    returns = migration.split("returns table", 1)[1].split("language plpgsql", 1)[0]
    assert "event_id bigint" in returns
    assert "vector_similarity double precision" in returns
    assert all(field not in returns for field in ("anchor_event_id", "card_snapshot", "title text", "tags text[]", "distance"))
    assert "from public, anon, authenticated" in migration
    assert "to service_role" in migration


def test_kaggle_build_receipt_reads_compact_related_counters(monkeypatch, tmp_path) -> None:
    builder = _load_kaggle_builder_module()
    site = tmp_path / "site"
    data = site / "src" / "data"
    data.mkdir(parents=True)
    receipt = {
        "schema_version": "static_related_retrieval_receipt_v1",
        "rpc": "event_related_candidates_compact_by_event_id_v1",
        "request_count": 9,
        "row_count": 42,
        "response_bytes": 1234,
    }
    (data / "preview-related.json").write_text(
        json.dumps({"retrieval_receipt": receipt}), encoding="utf-8"
    )
    monkeypatch.setattr(builder, "SITE_DIR", site)

    assert builder.read_related_retrieval_receipt() == {"status": "recorded", **receipt}


def test_kaggle_runner_and_kernel_forward_compact_response_budgets() -> None:
    root = Path(__file__).resolve().parents[1]
    runner = (root / "scripts" / "run_static_site_builder_kaggle.py").read_text(encoding="utf-8")
    kernel = (root / "kaggle" / "StaticSiteBuilder" / "static_site_builder.py").read_text(encoding="utf-8")
    for source in (runner, kernel):
        assert "--related-response-max-bytes" in source
        assert "--related-total-response-max-bytes" in source
    assert "'related_retrieval': related_retrieval" in kernel


def test_pgvector_similarity_is_not_promoted_by_category_or_facets(monkeypatch) -> None:
    exporter = _load_exporter_module()
    events = [_related_event(i, title, day=i) for i, title in (
        (1, "Матч женской лиги"), (2, "Дни литературы"),
        (3, "Финал женской лиги"), (4, "Лига КВН"))]
    for event in events:
        event.update(event_type="краеведение", topics=["KRAEVEDENIE_KALININGRAD_OBLAST"],
                     city="Калининград", venue_name="Общая площадка")
    events[2].update(event_type="спорт", topics=["ACTIVE"], city="Другой город")
    scores = {2: 0.689028663, 3: 0.832861571, 4: 0.776931994}
    monkeypatch.setattr(exporter, "personalization_supabase_request",
                        lambda _rpc, payload, **_kw: [
                            {"event_id": i, "vector_similarity": score}
                            for i, score in scores.items()
                        ] if payload["p_anchor_event_id"] == 1 else [])
    chain = exporter.build_pgvector_related_chain(events, current_date="2026-08-01")["1"]
    assert [item["event_id"] for item in chain] == [3, 4, 2]
    assert [item["event_id"] for item in chain if item["slot_type"] == "pure_related"] == [3]
    assert all(item["related_score"] == round(scores[item["event_id"]], 4) for item in chain)
    # Equal titles may remain discoverable, but cannot manufacture a vector match.
    events[1]["title"] = events[0]["title"]
    chain = exporter.build_pgvector_related_chain(events, current_date="2026-08-01")["1"]
    literature = next(item for item in chain if item["event_id"] == 2)
    assert literature["slot_type"] == "adjacent_discovery"
    assert literature["related_score"] == round(scores[2], 4)


def test_related_audit_completes_uncached_unchanged_anchors_during_import(monkeypatch) -> None:
    exporter = _load_exporter_module()
    monkeypatch.setenv('GOOGLE_API_KEY4', 'unit-test-only')
    monkeypatch.setenv('STATIC_SITE_GEMMA_RELATED_PASSES', '1')
    calls = []

    def audit(**kwargs):
        calls.append(kwargs['anchor']['id'])
        return {event['id']: {'llm_semantic_score': .8, 'confidence': .9,
                'reject': False, 'similarity_class': 'highly_similar'}
                for event in kwargs['candidates']}

    monkeypatch.setattr(exporter, 'call_gemma_related_audit', audit)
    events = [{'id': 1, 'title': 'Открытый микрофон'},
              {'id': 2, 'title': 'Сольный стендап'},
              {'id': 3, 'title': 'Новая выставка'}]
    cache = {}

    def run():
        chains = {str(i): [{'event_id': 3 - i, 'vector_similarity': .8,
                           'related_score': .8, 'slot_type': 'pure_related'}]
                  for i in (1, 2)}
        return exporter.maybe_apply_gemma_audit(events, chains, enabled=True,
            model='models/gemma-4-26b-a4b-it', key_env='GOOGLE_API_KEY4',
            cache=cache, max_anchors=0, changed_event_ids={3})[1]

    cold = run()
    assert cold['verified_event_ids'] == [1, 2, 3]
    assert cold['status'] == 'ok'
    assert calls == [1, 2]
    warm = run()
    assert warm['status'] == 'ok' and warm['cache_hits'] == 2
    assert calls == [1, 2]


def test_related_audit_uses_semantics_without_generated_category() -> None:
    exporter = _load_exporter_module()
    event = {'id': 1, 'title': 'Матч женской баскетбольной лиги',
             'summary': 'Баскетбольный матч', 'topics': ['kraevedenie_kaliningrad_oblast']}
    prompt = exporter.build_gemma_related_audit_prompt(anchor=event, candidates=[event], fact_max_chars=360)
    assert '<category>' not in prompt
    assert 'Баскетбольный матч' in prompt


def test_related_audit_retry_respects_shared_minute_bucket(monkeypatch) -> None:
    from google_ai.exceptions import RateLimitError
    exporter = _load_exporter_module()
    monkeypatch.setenv('GOOGLE_API_KEY4', 'unit-test-only')
    monkeypatch.setenv('STATIC_SITE_GEMMA_RELATED_MAX_ATTEMPTS', '2')
    monkeypatch.setenv('STATIC_SITE_GEMMA_RELATED_RETRY_BACKOFF_SEC', '10')
    monkeypatch.setenv('STATIC_SITE_GEMMA_RELATED_PASSES', '1')
    calls = []
    waits = []
    def audit(**kwargs):
        calls.append(kwargs)
        if len(calls) == 1:
            raise RateLimitError(blocked_reason='tpm', retry_after_ms=42000)
        return {2: {'llm_semantic_score': .8, 'confidence': .9, 'reject': False,
                    'similarity_class': 'highly_similar'}}
    monkeypatch.setattr(exporter, 'call_gemma_related_audit', audit)
    monkeypatch.setattr(exporter.time, 'sleep', waits.append)
    chains = {'1': [{'event_id': 2, 'vector_similarity': .78, 'related_score': .78,
                     'slot_type': 'adjacent_discovery'}]}
    result, meta = exporter.maybe_apply_gemma_audit(
        [{'id': 1, 'title': 'Открытый микрофон'}, {'id': 2, 'title': 'Сольный стендап'}],
        chains, enabled=True, model='models/gemma-4-26b-a4b-it', key_env='GOOGLE_API_KEY4',
        cache={}, max_anchors=0)
    assert waits == [42.0]
    assert len(calls) == 2
    assert result['1'][0]['slot_type'] == 'pure_related'
    assert meta['status'] == 'ok'


@pytest.mark.asyncio
async def test_related_audit_inherits_operator_normal_pool_and_keeps_unambiguous_requested_ids(monkeypatch) -> None:
    import google_ai.client
    exporter = _load_exporter_module()
    monkeypatch.setenv('GOOGLE_API_KEY4', 'unit-test-only')
    monkeypatch.setenv('GOOGLE_AI_NORMAL_KEY_ENVS', 'GOOGLE_API_KEY,GOOGLE_API_KEY4')
    captured = {}
    class Client:
        def __init__(self, **kwargs):
            captured.update(kwargs)
        async def generate_content_async(self, **kwargs):
            return json.dumps({'ranked': [{'event_id': i, 'llm_semantic_score': .8,
                   'similarity_class': 'highly_similar', 'confidence': .9, 'reject': False}
                    for i in (2, 0, 3, 3, 1, 3)]}), None
    monkeypatch.setattr(google_ai.client, 'GoogleAIClient', Client)
    monkeypatch.setattr(exporter, 'supabase_limiter_client', object)
    result = await exporter.call_gemma_related_audit_async(
        model='models/gemma-4-26b-a4b-it', key_env='GOOGLE_API_KEY4',
        anchor={'id': 1, 'title': 'Standup'},
        candidates=[{'id': 2, 'title': 'Comedy'}, {'id': 3, 'title': 'Matinee'}])
    assert set(result) == {2}
    assert captured['reserve_key_envs'] == 'GOOGLE_API_KEY,GOOGLE_API_KEY4'
    assert result[2]['llm_semantic_score'] == .8


def test_occurrence_and_duplicate_verdicts_never_become_semantic_recommendations(monkeypatch) -> None:
    exporter = _load_exporter_module()
    monkeypatch.setenv('GOOGLE_API_KEY4', 'unit-test-only')
    monkeypatch.setenv('STATIC_SITE_GEMMA_RELATED_PASSES', '1')
    monkeypatch.setattr(exporter.time, 'sleep', lambda _: None)
    monkeypatch.setattr(exporter, 'call_gemma_related_audit', lambda **_: {
        2: {'llm_semantic_score': .99, 'confidence': .95, 'reject': False,
            'similarity_class': 'same_occurrence_group'},
        3: {'llm_semantic_score': .99, 'confidence': .95, 'reject': False,
            'similarity_class': 'duplicate_same_slot'},
        4: {'llm_semantic_score': .8, 'confidence': .9, 'reject': False,
            'similarity_class': 'highly_similar'},
    })
    events = [{'id': i, 'title': f'Event {i}'} for i in range(1, 5)]
    chains = {'1': [{'event_id': i, 'vector_similarity': .95, 'related_score': .95,
                     'slot_type': 'pure_related'} for i in (2, 3, 4)]}
    result, _ = exporter.maybe_apply_gemma_audit(events, chains, enabled=True,
        model='models/gemma-4-26b-a4b-it', key_env='GOOGLE_API_KEY4', cache={}, max_anchors=0)
    assert [item['event_id'] for item in result['1']] == [4]


def test_related_verifier_keeps_description_beyond_short_caption() -> None:
    exporter = _load_exporter_module()
    event = {'id': 1, 'title': 'Лекция', 'summary': 'Краткая подпись',
             'description_html': '<p>История фотографии и документальные снимки</p>'}
    block = exporter._related_audit_event_block(event, tag='event', fact_max_chars=360)
    assert 'История фотографии и документальные снимки' in block
    assert '<p>' not in block and '&lt;p&gt;' not in block


def test_strict_anchor_flag_requires_completed_audit_and_accepts_empty_candidates(monkeypatch):
    exporter = _load_exporter_module()
    monkeypatch.setenv('GOOGLE_API_KEY4', 'unit-test-only')
    monkeypatch.setenv('STATIC_SITE_GEMMA_RELATED_PASSES', '2')
    monkeypatch.setenv('STATIC_SITE_GEMMA_RELATED_CANDIDATE_LIMIT', '6')
    monkeypatch.setenv('STATIC_SITE_GEMMA_RELATED_MAX_ATTEMPTS', '1')
    events = [_related_event(i, f'Event {i}', day=i) for i in range(1, 9)]
    def audit(**kwargs):
        if kwargs['candidates'][0]['id'] == 8:
            raise RuntimeError('second audit pass failed')
        return {e['id']: {'llm_semantic_score': .8, 'confidence': .9, 'reject': False,
                         'similarity_class': 'highly_similar'} for e in kwargs['candidates']}
    monkeypatch.setattr(exporter, 'call_gemma_related_audit', audit)
    monkeypatch.setattr(exporter, 'build_pgvector_related_chain', lambda *a, **k: {
        str(i): ([{'event_id': j, 'vector_similarity': .9, 'related_score': .9,
                   'slot_type': 'pure_related'} for j in range(2, 9)] if i == 1 else [])
        for i in range(1, 9)})
    result = exporter.build_related(events, current_date='2026-07-20', related_mode='pgvector',
                                    gemma_verify=True)
    assert result['related']['1']['pure_related']
    assert not result['related']['1']['strict_verified']
    assert result['related']['2']['strict_verified']  # No candidates is a complete empty result.
    assert not result['strict_verified_related']
    assert result['gemma_verification']['status'] == 'partial'


def test_related_cold_budget_preserves_later_cache_and_empty_anchors(monkeypatch):
    exporter = _load_exporter_module()
    monkeypatch.setenv('GOOGLE_API_KEY4', 'unit-test-only')
    monkeypatch.setenv('STATIC_SITE_GEMMA_RELATED_PASSES', '1')
    calls = []

    def audit(**kwargs):
        calls.append(kwargs['anchor']['id'])
        return {candidate['id']: {'llm_semantic_score': .8, 'confidence': .9,
                'reject': False, 'similarity_class': 'highly_similar'}
                for candidate in kwargs['candidates']}

    monkeypatch.setattr(exporter, 'call_gemma_related_audit', audit)
    cache = {}
    events = [{'id': i, 'title': f'Event {i}'} for i in range(1, 5)]

    def run(selected, limit, only=None):
        chains = {str(event['id']): ([{'event_id': 2 if event['id'] == 1 else 1,
            'vector_similarity': .8, 'related_score': .8, 'slot_type': 'pure_related'}]
            if event['id'] != 4 and (only is None or event['id'] in only) else [])
            for event in selected}
        return exporter.maybe_apply_gemma_audit(selected, chains, enabled=True,
            model='models/gemma-4-26b-a4b-it', key_env='GOOGLE_API_KEY4',
            cache=cache, max_anchors=limit)[1]

    run(events, 0, {1})  # An older anchor already has a strict semantic verdict.
    calls.clear()
    first = run(list(reversed(events)), 1)
    assert calls == [3]  # Newest uncached ID first, not old catalog order.
    assert first['verified_event_ids'] == [1, 3, 4]
    assert first['cache_hits'] == 1 and first['attempted_anchors'] == 1
    assert first['status'] == 'partial'  # Unreviewed anchor2 stays unverified.
    second = run(events, 1)
    assert calls == [3, 2]
    assert second['verified_event_ids'] == [1, 2, 3, 4]
    assert second['status'] == 'ok'
    warm = run(events, 1)
    assert calls == [3, 2]  # Repeated warm progress spends no new calls.
    assert warm['cache_hits'] == 3 and warm['attempted_anchors'] == 0
    assert warm['verified_event_ids'] == [1, 2, 3, 4]


@pytest.mark.parametrize('limit, changed, expected_calls', [
    (1, {2}, [2]), (1, set(), [3]), (0, {2}, [1, 2, 3])])
def test_related_cold_budget_prioritizes_changed_but_zero_remains_unbounded(
        monkeypatch, limit, changed, expected_calls):
    exporter = _load_exporter_module()
    monkeypatch.setenv('GOOGLE_API_KEY4', 'unit-test-only')
    monkeypatch.setenv('STATIC_SITE_GEMMA_RELATED_PASSES', '1')
    calls = []

    def audit(**kwargs):
        calls.append(kwargs['anchor']['id'])
        return {candidate['id']: {'llm_semantic_score': .8, 'confidence': .9,
                'reject': False, 'similarity_class': 'highly_similar'}
                for candidate in kwargs['candidates']}

    monkeypatch.setattr(exporter, 'call_gemma_related_audit', audit)
    events = [{'id': i, 'title': f'Event {i}'} for i in range(1, 4)]
    chains = {str(i): [{'event_id': 2 if i == 1 else 1, 'vector_similarity': .8,
              'related_score': .8, 'slot_type': 'pure_related'}] for i in (1, 2, 3)}
    _, meta = exporter.maybe_apply_gemma_audit(events, chains, enabled=True,
        model='models/gemma-4-26b-a4b-it', key_env='GOOGLE_API_KEY4',
        cache={}, max_anchors=limit, changed_event_ids=changed)
    assert calls == expected_calls
    assert meta['verified_event_ids'] == sorted(expected_calls)


def test_shrinking_catalog_persists_bounded_audit_progress(tmp_path, monkeypatch):
    exporter = _load_exporter_module()
    monkeypatch.setenv('GOOGLE_API_KEY4', 'unit-test-only')
    monkeypatch.setenv('STATIC_SITE_GEMMA_RELATED_PASSES', '1')
    monkeypatch.delenv('STATIC_SITE_ALLOW_RELATED_CACHE_SHRINK', raising=False)
    cache_path = tmp_path / 'related-cache.json'
    old_audit = {'99': {'llm_semantic_score': .8}}
    cache_path.write_text(json.dumps({'event_ids': [1, 2, 3, 4],
        'gemma_audit_cache': {'previous-verdict': old_audit}}))
    events = [{'id': i, 'title': f'Event {i}'} for i in (1, 2, 3)]
    calls = []

    def audit(**kwargs):
        calls.append(kwargs['anchor']['id'])
        return {candidate['id']: {'llm_semantic_score': .8, 'confidence': .9,
                'reject': False, 'similarity_class': 'highly_similar'}
                for candidate in kwargs['candidates']}

    monkeypatch.setattr(exporter, 'call_gemma_related_audit', audit)
    monkeypatch.setattr(exporter, 'build_pgvector_related_chain', lambda *a, **k: {
        str(i): [{'event_id': 2 if i == 1 else 1, 'vector_similarity': .8,
                  'related_score': .8, 'slot_type': 'pure_related'}] for i in (1, 2, 3)})
    retained_keys = set()
    for expected_ready in (1, 2, 3, 3):
        result = exporter.build_related(events, current_date='2026-11-15',
            related_mode='pgvector', cache_path=cache_path, gemma_verify=True,
            gemma_max_anchors=1)
        assert result['cache']['written']
        assert len(result['gemma_verification']['verified_event_ids']) == expected_ready
        current_keys = set(json.loads(cache_path.read_text())['gemma_audit_cache'])
        assert retained_keys.issubset(current_keys), 'successful progress must persist'
        retained_keys = current_keys
    assert calls == [3, 2, 1]
    assert result['strict_verified_related']
    assert result['gemma_verification']['cache_hits'] == 3
    saved = json.loads(cache_path.read_text())
    assert saved['event_ids'] == [1, 2, 3]
    assert 'previous-verdict' not in saved['gemma_audit_cache']
    assert len(saved['gemma_audit_cache']) == 3


@pytest.mark.parametrize('first_reply', ['complete', 'partial', 'empty'])
def test_partial_related_batches_survive_save_and_resume(tmp_path, monkeypatch, first_reply):
    exporter = _load_exporter_module()
    monkeypatch.setenv('GOOGLE_API_KEY4', 'unit-test-only')
    monkeypatch.setenv('STATIC_SITE_GEMMA_RELATED_PASSES', '2')
    monkeypatch.setenv('STATIC_SITE_GEMMA_RELATED_CANDIDATE_LIMIT', '6')
    monkeypatch.setenv('STATIC_SITE_GEMMA_RELATED_MAX_ATTEMPTS', '1')
    events = [{'id': i, 'title': f'Programme {i}', 'date': '2026-12-01'} for i in range(1, 14)]
    calls = []
    cycle = 1
    def retrieve(*args, **kwargs):
        return {'1': [{'event_id': i, 'vector_similarity': .8, 'related_score': .8,
                        'slot_type': 'adjacent_discovery'} for i in range(2, 14)]}
    def audit(**kwargs):
        ids = [event['id'] for event in kwargs['candidates']]
        calls.append((kwargs['model'], ids))
        if cycle == 1 and ids[0] == 8:
            raise RuntimeError('provider minute bucket exhausted')
        if cycle == 1 and ids[0] == 2 and first_reply != 'complete':
            ids = [] if first_reply == 'empty' else [2, 3, 0]
        return {i: {'llm_semantic_score': .8, 'confidence': .9,
                    'reject': False, 'similarity_class': 'highly_similar'} for i in ids}
    monkeypatch.setattr(exporter, 'build_pgvector_related_chain', retrieve)
    monkeypatch.setattr(exporter, 'call_gemma_related_audit', audit)
    path = tmp_path / 'cache.json'
    def run():
        return exporter.build_related(events, current_date='2026-11-15',
            related_mode='pgvector', cache_path=path, gemma_verify=True,
            gemma_max_anchors=20, anchor_ids={1})
    first = run()
    assert not first['related']['1']['strict_verified']
    cycle = 2
    second = run()
    assert second['related']['1']['strict_verified']
    gemma = 'models/gemma-4-26b-a4b-it'
    lite = 'models/gemini-3.5-flash-lite'
    initial = [(gemma, list(range(2, 8)))]
    if first_reply == 'partial':
        initial.append((lite, list(range(4, 8))))
    initial.append((gemma, list(range(8, 14))))
    resumed = [(gemma, list(range(2, 8)))] if first_reply == 'empty' else []
    assert calls == initial + resumed + [(gemma, list(range(8, 14)))]
    assert 0 not in second['related']['1']['pure_related']
    before_edit = len(calls)
    cycle = 3
    events[1]['title'] = 'Changed source programme'
    third = run()
    assert third['related']['1']['strict_verified']
    assert calls[-1] == (gemma, list(range(2, 8)))
    assert len(calls) == before_edit + 1, 'a changed peer invalidates only its batch'


@pytest.mark.parametrize('scoped', [True, False])
def test_legacy_verified_packet_repairs_only_missing_verdicts(tmp_path, monkeypatch, scoped):
    exporter = _load_exporter_module()
    monkeypatch.setenv('GOOGLE_API_KEY4', 'unit-test-only')
    monkeypatch.setenv('STATIC_SITE_GEMMA_RELATED_PASSES', '2')
    monkeypatch.setenv('STATIC_SITE_GEMMA_RELATED_CANDIDATE_LIMIT', '6')
    monkeypatch.setenv('STATIC_SITE_GEMMA_RELATED_MAX_ATTEMPTS', '1')
    ids = list(range(2, 14))
    events = [{'id': i, 'title': f'Event {i}', 'date': '2026-12-01'} for i in [1, *ids]]
    def retrieve(*args, **kwargs):
        return {str(e['id']): ([{'event_id': i, 'vector_similarity': .8, 'related_score': .8}
                                 for i in ids] if e['id'] == 1 else []) for e in events}
    calls = []
    def audit(**kwargs):
        requested = [e['id'] for e in kwargs['candidates']]
        calls.append(requested)
        return {i: {'llm_semantic_score': .8, 'confidence': .9, 'reject': False,
                    'similarity_class': 'highly_similar'} for i in requested}
    monkeypatch.setattr(exporter, 'build_pgvector_related_chain', retrieve)
    monkeypatch.setattr(exporter, 'call_gemma_related_audit', audit)
    path = tmp_path / 'cache.json'
    def run(anchors):
        return exporter.build_related(events, current_date='2026-11-16', related_mode='pgvector',
            cache_path=path, gemma_verify=True, anchor_ids=anchors)
    assert run(None)['strict_verified_related']
    cache = json.loads(path.read_text())
    for packet in cache['gemma_audit_cache'].values():
        if '3' in packet:
            packet['0'] = packet.pop('3')
    path.write_text(json.dumps(cache))
    calls.clear()
    if scoped:
        untargeted = run({12})
        assert not untargeted['related']['1']['strict_verified']
        assert untargeted['related']['12']['strict_verified']
        assert not calls
    repaired = run({1} if scoped else None)
    assert repaired['strict_verified_related']
    assert calls == [[3]]
    assert not any('0' in p for p in json.loads(path.read_text())['gemma_audit_cache'].values())
    assert run(None)['strict_verified_related']
    assert calls == [[3]]


def test_lite_recovers_only_missing_id_after_gemma_retries_and_reuses_cache(monkeypatch):
    exporter = _load_exporter_module()
    monkeypatch.setenv("GOOGLE_API_KEY4", "test-only")
    monkeypatch.setenv("STATIC_SITE_GEMMA_RELATED_PASSES", "1")
    monkeypatch.setenv("STATIC_SITE_GEMMA_RELATED_MAX_ATTEMPTS", "2")
    monkeypatch.setenv("STATIC_SITE_GEMMA_RELATED_RETRY_BACKOFF_SEC", "0")
    calls = []
    stages = []
    monkeypatch.setattr(exporter, 'log_stage', lambda stage, **fields: stages.append((stage, fields)))

    def audit(**kwargs):
        ids = [event["id"] for event in kwargs["candidates"]]
        calls.append((kwargs["model"], ids))
        if kwargs["model"] == "models/gemini-3.5-flash-lite":
            assert ids == [3]
            return {3: {"llm_semantic_score": .82, "confidence": .9,
                        "reject": False, "similarity_class": "highly_similar"}}
        if len(calls) == 1:
            return {2: {"llm_semantic_score": .75, "confidence": .9,
                        "reject": False, "similarity_class": "thematically_close"}}
        raise RuntimeError("Gemma HTTP 503")

    monkeypatch.setattr(exporter, "call_gemma_related_audit", audit)
    events = [{"id": i, "title": f"Real programme {i}"} for i in range(1, 4)]
    cache = {}

    def run():
        chains = {"1": [
            {"event_id": i, "vector_similarity": .82, "related_score": .82,
             "slot_type": "adjacent_discovery"} for i in (2, 3)
        ]}
        return exporter.maybe_apply_gemma_audit(
            events, chains, enabled=True, model="models/gemma-4-26b-a4b-it",
            key_env="GOOGLE_API_KEY4", cache=cache, max_anchors=0, anchor_ids={1})

    result, meta = run()
    assert calls == [
        ("models/gemma-4-26b-a4b-it", [2, 3]),
        ("models/gemma-4-26b-a4b-it", [3]),
        ("models/gemini-3.5-flash-lite", [3]),
    ]
    assert meta["verified_event_ids"] == [1]
    assert [(fields['anchor_event_id'], fields['pass_index'], fields['model'],
             fields['candidate_count'], fields['status'])
            for stage, fields in stages if stage == 'gemma_audit_lite'] == [
                (1, 1, 'models/gemini-3.5-flash-lite', 1, 'ok')]
    assert not meta["errors"]
    assert len([a for a in meta["attempts"] if a["model"].endswith("flash-lite")]) == 1
    assert [x["event_id"] for x in result["1"] if x["slot_type"] == "pure_related"] == [3, 2]
    assert "gemini35_lite_audit" in result["1"][0]["reason_codes"]
    assert "gemma4_26b_audit" in result["1"][1]["reason_codes"]
    assert any(v.get("_verified_model") == "models/gemini-3.5-flash-lite"
               for packet in cache["gemma_audit_cache"].values() for v in packet.values())
    _, warm = run()
    assert warm["cache_hits"] == 1
    assert len(calls) == 3


def test_lite_never_replaces_scored_low_gemma_or_wholly_failed_pass(monkeypatch):
    exporter = _load_exporter_module()
    monkeypatch.setenv("GOOGLE_API_KEY4", "test-only")
    monkeypatch.setenv("STATIC_SITE_GEMMA_RELATED_PASSES", "1")
    monkeypatch.setenv("STATIC_SITE_GEMMA_RELATED_MAX_ATTEMPTS", "1")
    events = [{"id": 1, "title": "Anchor"}, {"id": 2, "title": "Peer"}]
    calls = []

    def audit(**kwargs):
        calls.append(kwargs["model"])
        assert kwargs["model"] == "models/gemma-4-26b-a4b-it", "no blanket Lite fallback"
        if len(calls) == 2:
            raise RuntimeError("Gemma unavailable for whole pass")
        return {2: {"llm_semantic_score": .70, "confidence": .95,
                    "reject": False, "similarity_class": "thematically_close"}}

    monkeypatch.setattr(exporter, "call_gemma_related_audit", audit)

    def run():
        return exporter.maybe_apply_gemma_audit(
            events, {"1": [{"event_id": 2, "vector_similarity": .9,
                            "related_score": .9, "slot_type": "adjacent_discovery"}]},
            enabled=True, model="models/gemma-4-26b-a4b-it",
            key_env="GOOGLE_API_KEY4", cache={}, max_anchors=0, anchor_ids={1})

    first, meta = run()
    assert meta["verified_event_ids"] == [1]
    assert first["1"][0]["llm_semantic_score"] == .7
    assert first["1"][0]["slot_type"] == "adjacent_discovery"
    second, failed = run()
    assert failed["verified_event_ids"] == []
    assert failed["errors"]
    assert second["1"][0].get("llm_semantic_score") is None
    assert calls == ["models/gemma-4-26b-a4b-it"] * 2


@pytest.mark.parametrize('state', ['cold', 'full', 'passes', 'scoped', 'complete'])
def test_partial_verdict_ids_do_not_complete_full_or_scoped_cache(state, tmp_path, monkeypatch):
    exporter = _load_exporter_module()
    monkeypatch.setenv('GOOGLE_API_KEY4', 'unit-test-only')
    monkeypatch.setenv('STATIC_SITE_GEMMA_RELATED_PASSES', '2')
    monkeypatch.setenv('STATIC_SITE_GEMMA_RELATED_CANDIDATE_LIMIT', '10')
    monkeypatch.setenv('STATIC_SITE_GEMMA_RELATED_MAX_ATTEMPTS', '1')
    events = [_related_event(i, f'Event {i}', day=20) for i in range(1, 22)]
    raw = {'1': [{'event_id': i, 'vector_similarity': .8, 'related_score': .8,
                  'slot_type': 'pure_related'} for i in range(2, 22)]}
    raw.update({str(i): [] for i in range(2, 22)})
    monkeypatch.setattr(exporter, 'build_pgvector_related_chain', lambda *a, **k: raw.copy())
    cache_path = tmp_path / 'cache.json'
    calls = []
    incomplete = False

    def audit(**kwargs):
        ids = [e['id'] for e in kwargs['candidates']]
        calls.append(ids)
        result = {i: {'llm_semantic_score': .8, 'confidence': .9, 'reject': False,
                      'similarity_class': 'highly_similar'} for i in ids}
        if incomplete and ids[0] == 2:
            for i in (2, 3, 4):
                result.pop(i)
            result[0] = {'llm_semantic_score': .8, 'confidence': .9, 'reject': False,
                         'similarity_class': 'highly_similar'}  # Unrequested ID is ignored.
        return result

    monkeypatch.setattr(exporter, 'call_gemma_related_audit', audit)

    def run(scoped=False):
        return exporter.build_related(events, current_date='2026-07-20', related_mode='pgvector',
            cache_path=cache_path, gemma_verify=True, anchor_ids={1} if scoped else None)

    if state != 'cold':
        assert run()['related']['1']['strict_verified']
        saved = json.loads(cache_path.read_text())
        for verdicts in saved['gemma_audit_cache'].values():
            if '2' in verdicts:
                for i in ('2', '3', '4'):
                    verdicts.pop(i)
                verdicts['0'] = dict(verdicts['5'])
        if state == 'passes':
            saved['gemma_audit_cache'] = {
                key: value for key, value in saved['gemma_audit_cache'].items()
                if '12' not in value or '5' not in value}
        cache_path.write_text(json.dumps(saved))
        calls.clear()
    incomplete = state != 'complete'
    result = run(scoped=state == 'scoped')
    assert result['related']['1']['strict_verified'] == (state == 'complete')
    assert result['related']['2']['strict_verified']  # Healthy empty anchors still finish.
    if state == 'cold':
        expected_calls = [list(range(2, 12)), [2, 3, 4], list(range(12, 22))]
    else:
        expected_calls = [[2, 3, 4]] * (1 if state == 'complete' else 2)
    assert calls == expected_calls
    assert 5 in result['related']['1']['pure_related']
    if state == 'complete':
        calls.clear()
        assert run()['related']['1']['strict_verified']
        assert not calls


def test_missing_catalog_candidate_does_not_complete_requested_audit(monkeypatch):
    exporter = _load_exporter_module()
    monkeypatch.setenv('GOOGLE_API_KEY4', 'unit-test-only')
    events = [{'id': 1, 'title': 'Anchor'}, {'id': 2, 'title': 'Known peer'}]
    monkeypatch.setattr(exporter, 'call_gemma_related_audit', lambda **kwargs: {
        e['id']: {'llm_semantic_score': .8, 'confidence': .9, 'reject': False,
                  'similarity_class': 'highly_similar'} for e in kwargs['candidates']})
    chains = {'1': [{'event_id': i, 'related_score': .8, 'vector_similarity': .8,
                     'slot_type': 'pure_related'} for i in (2, 999)]}
    result, meta = exporter.maybe_apply_gemma_audit(events, chains, enabled=True,
        model='models/gemma-4-26b-a4b-it', key_env='GOOGLE_API_KEY4', cache={}, max_anchors=0)
    assert 1 not in meta['verified_event_ids']
    assert 2 in meta['verified_event_ids']
    assert next(item for item in result['1'] if item['event_id'] == 2)['llm_semantic_score'] == .8


def test_scoped_pgvector_targets_do_not_expand_to_every_uncached_catalog_event(
    tmp_path, monkeypatch
):
    exporter = _load_exporter_module()
    events = [_related_event(i, f"Event {i}", day=(i % 28) + 1) for i in range(1, 31)]
    previous_fingerprints = {
        str(event["id"]): exporter.event_fingerprint(event) for event in events[:2]
    }
    # This cached event changed; uncached catalog IDs must not all become
    # incremental targets merely because the cache covers an earlier slice.
    events[1]["title"] = "Changed cached event"
    cached_chains = {
        "1": [{"event_id": 2, "related_score": 0.9, "vector_similarity": 0.9,
               "slot_type": "pure_related"}],
        "2": [{"event_id": 1, "related_score": 0.9, "vector_similarity": 0.9,
               "slot_type": "pure_related"}],
    }
    cache = {
        "schema_version": exporter.PGVECTOR_RELATED_CACHE_SCHEMA_VERSION,
        "algorithm": exporter.PGVECTOR_RELATED_ALGORITHM,
        "embedding_model": "gemini-embedding-2",
        "embedding_document_version": "related_v1",
        "related_corpus_revision": "a" * 64,
        "event_ids": [1, 2],
        "event_fingerprints": previous_fingerprints,
        "chains": cached_chains,
        "raw_chains": cached_chains,
        "gemma_verified_event_ids": [],
        "gemma_audit_cache": {},
    }
    monkeypatch.setattr(exporter, "load_related_cache", lambda _path: cache)
    monkeypatch.setattr(exporter, "save_related_cache", lambda _path, _payload: True)
    observed = {}

    def fake_build(items, **kwargs):
        observed["anchor_ids"] = set(kwargs["anchor_ids"])
        kwargs["graph_meta_out"].update({"policy": "test", "event_count": len(items)})
        kwargs["retrieval_receipt_out"].update({
            "request_count": len(observed["anchor_ids"]),
            "row_count": len(observed["anchor_ids"]),
        })
        return {
            str(anchor_id): [{
                "event_id": 1,
                "related_score": 0.9,
                "vector_similarity": 0.9,
                "slot_type": "pure_related",
                "reason_codes": [],
                "retrieval_sources": ["supabase_pgvector", "event_embedding"],
            }]
            for anchor_id in observed["anchor_ids"]
        }

    monkeypatch.setattr(exporter, "build_pgvector_related_chain", fake_build)
    result = exporter.build_related(
        events,
        current_date="2026-12-29",
        anchor_ids={29, 30},
        related_mode="pgvector",
        cache_path=tmp_path / "related.json",
        gemma_verify=False,
        related_corpus_revision="b" * 64,
    )

    assert observed["anchor_ids"] == {2, 29, 30}
    assert result["cache"]["state"] == "incremental"
    assert set(result["related"]) == {str(event["id"]) for event in events}


def test_empty_scoped_pgvector_selection_keeps_new_catalog_ids_incremental(
    tmp_path, monkeypatch
):
    exporter = _load_exporter_module()
    events = [_related_event(i, f"Event {i}", day=i) for i in range(1, 4)]
    cached_events = events[:2]
    cached_chains = {
        str(event["id"]): [] for event in cached_events
    }
    cache = {
        "schema_version": exporter.PGVECTOR_RELATED_CACHE_SCHEMA_VERSION,
        "algorithm": exporter.PGVECTOR_RELATED_ALGORITHM,
        "embedding_model": "gemini-embedding-2",
        "embedding_document_version": "related_v1",
        "related_corpus_revision": "a" * 64,
        "event_ids": [1, 2],
        "event_fingerprints": {
            str(event["id"]): exporter.event_fingerprint(event)
            for event in cached_events
        },
        "chains": cached_chains,
        "raw_chains": cached_chains,
        "gemma_verified_event_ids": [],
        "gemma_audit_cache": {},
    }
    monkeypatch.setattr(exporter, "load_related_cache", lambda _path: cache)
    monkeypatch.setattr(exporter, "save_related_cache", lambda _path, _payload: True)
    observed = {}

    def fake_build(items, **kwargs):
        observed["anchor_ids"] = set(kwargs["anchor_ids"])
        kwargs["graph_meta_out"].update({"policy": "test", "event_count": len(items)})
        kwargs["retrieval_receipt_out"].update({
            "request_count": len(observed["anchor_ids"]),
            "row_count": len(observed["anchor_ids"]),
        })
        return {
            "3": [{
                "event_id": 1,
                "related_score": 0.9,
                "vector_similarity": 0.9,
                "slot_type": "pure_related",
                "reason_codes": [],
                "retrieval_sources": ["supabase_pgvector", "event_embedding"],
            }]
        }

    monkeypatch.setattr(exporter, "build_pgvector_related_chain", fake_build)
    result = exporter.build_related(
        events,
        current_date="2026-12-29",
        anchor_ids=set(),
        related_mode="pgvector",
        cache_path=tmp_path / "related.json",
        gemma_verify=False,
        related_corpus_revision="a" * 64,
    )

    assert observed["anchor_ids"] == {3}
    assert result["cache"]["state"] == "incremental"
    assert result["related"]["3"]["similar"] == [1]


def test_scoped_pgvector_retrieval_emits_per_anchor_progress(monkeypatch):
    exporter = _load_exporter_module()
    events = [
        _related_event(1, "One", day=1),
        _related_event(2, "Two", day=2),
        _related_event(3, "Three", day=3),
        _related_event(4, "Four", day=4),
    ]
    stages = []
    calls = []

    def request(_name, payload, **_kwargs):
        anchor_id = int(payload["p_anchor_event_id"])
        calls.append(anchor_id)
        return [{"event_id": 1, "vector_similarity": 0.9}]

    monkeypatch.setattr(exporter, "personalization_supabase_request", request)
    monkeypatch.setattr(
        exporter, "log_stage", lambda stage, **fields: stages.append((stage, fields))
    )

    exporter.build_pgvector_related_chain(
        events, current_date="2026-12-29", anchor_ids={2, 4}
    )

    progress = [fields for stage, fields in stages if stage == "pgvector_anchor_progress"]
    assert calls == [2, 4]
    assert [item["anchor_event_id"] for item in progress] == [2, 4]
    assert [item["anchors_completed"] for item in progress] == [1, 2]
    assert all(item["anchor_count"] == 2 for item in progress)
