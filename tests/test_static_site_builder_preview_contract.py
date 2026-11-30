from __future__ import annotations

import importlib.util
import inspect
from pathlib import Path
import sqlite3

import pytest


ROOT = Path(__file__).resolve().parents[1]
BUILDER_PATH = ROOT / "kaggle" / "StaticSiteBuilder" / "static_site_builder.py"


def load_builder():
    spec = importlib.util.spec_from_file_location(
        "static_site_builder_preview_contract_test",
        BUILDER_PATH,
    )
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@pytest.mark.parametrize('profile', ['production-candidate', 'related-only'])
def test_frozen_catalog_export_preserves_vector_image_projection(tmp_path, monkeypatch, profile):
    import static_site_search_snapshot

    builder = load_builder()
    exporter = static_site_search_snapshot._load_exporter()
    site = tmp_path / 'site'
    (site / 'scripts').mkdir(parents=True)
    (site / 'scripts/export-production-preview-data.py').touch()
    snapshot = tmp_path / 'snapshot.sqlite'
    snapshot.touch()
    monkeypatch.setattr(builder, 'SITE_DIR', site)
    monkeypatch.setattr(builder, 'WORKING', tmp_path)
    monkeypatch.setattr(builder, 'find_input_file', lambda name: snapshot if name == 'snapshot.sqlite' else None)
    monkeypatch.setattr(builder, 'validate_snapshot_input', lambda *_args: {})
    monkeypatch.setattr(builder, 'validate_semantic_cache_contract', lambda *_args: {'mode': 'cold'})
    monkeypatch.setattr(builder, 'validate_build_clock', lambda *_args: {'effective_date': '2026-11-30', 'current_datetime': '2026-11-30T12:00:00+02:00'})
    monkeypatch.setattr(builder, 'status_event', lambda *_args, **_kwargs: None)
    monkeypatch.setattr(exporter, 'probe_image_dimensions', lambda *_args, **_kwargs: (320, 480))
    con = sqlite3.connect(':memory:')
    con.row_factory = sqlite3.Row
    con.execute('create table eventposter(id integer,event_id integer,supabase_url text,catbox_url text,ocr_text text,review_status text,display_order integer,width integer,height integer)')
    con.executemany('insert into eventposter values(?,42,?,NULL,NULL,\'approved\',?,NULL,NULL)', [
        (1, 'https://static.kenigevents.ru/p/a.webp', 0),
        (2, 'https://static.kenigevents.ru/p/b.webp', 1),
    ])

    def revision(skip_probes):
        monkeypatch.setattr(exporter, 'SKIP_IMAGE_PROBES', skip_probes)
        assets = exporter.collect_images(con, 42, '[]', 'Событие')[-1]
        return exporter.exported_search_catalog_revision([{'id': 42, 'image_assets': assets}])

    vector_revision = revision(True)
    assert revision(False) != vector_revision, 'successful network probes change the exact catalog payload'
    calls = []

    def run_export(command, **_kwargs):
        calls.append(command)
        assert revision('--skip-image-probes' in command) == vector_revision

    monkeypatch.setattr(builder, 'run', run_export)
    try:
        builder.export_preview_data_if_configured({
            'export_in_kaggle': True, 'sqlite_db_filename': 'snapshot.sqlite',
            'profile': profile,
        })
        assert len(calls) == 1
        con.execute('update eventposter set width=case id when 1 then 320 else 1600 end,height=case id when 1 then 480 else 2000 end')
        assert revision(True) == revision(False), 'stored geometry must keep both projections identical'
        monkeypatch.setattr(exporter, 'SKIP_IMAGE_PROBES', True)
        primary, _mode, _role, assets = exporter.collect_images(con, 42, '[]', 'Событие')
        assert primary.endswith('/b.webp'), 'tiny first image still yields to the adequate later image'
        assert (assets[0]['width'], assets[0]['height']) == (1600, 2000)
    finally:
        con.close()


def test_production_preview_contract_gate_is_ephemeral_and_isolated(
    tmp_path: Path, monkeypatch
) -> None:
    builder = load_builder()
    site = tmp_path / "site"
    site.mkdir()
    monkeypatch.setattr(builder, "SITE_DIR", site)
    monkeypatch.setattr(builder, "status_event", lambda *_args, **_kwargs: None)
    calls: list[tuple[list[str], dict[str, str]]] = []

    def fake_run(command, *, cwd, env, **_kwargs):
        calls.append((list(command), dict(env)))
        if command == ["npm", "run", "build:preview"]:
            (site / "dist" / env["PREVIEW_BUILD_ID"]).mkdir(parents=True)

    monkeypatch.setattr(builder, "run", fake_run)
    original_env = {
        "PREVIEW_BUILD_ID": "production-build",
        "PUBLIC_PREVIEW_BUILD_ID": "production-build",
        "SITE_BASE_PATH": "/production-build",
    }
    result = builder.run_production_preview_contract_gate(
        original_env,
        build_id="production-build-20260727",
    )

    assert [command for command, _env in calls] == [
        ["npm", "run", "build:preview"],
        ["npm", "run", "check:preview"],
    ]
    gate_ids = {env["PREVIEW_BUILD_ID"] for _command, env in calls}
    assert len(gate_ids) == 1
    gate_id = gate_ids.pop()
    assert gate_id == "preview-gate-production-build-20260727"
    assert all(env["PUBLIC_PREVIEW_BUILD_ID"] == gate_id for _command, env in calls)
    assert all(env["SITE_BASE_PATH"] == f"/{gate_id}" for _command, env in calls)
    assert original_env["PREVIEW_BUILD_ID"] == "production-build"
    assert result == {
        "status": "ok",
        "build_id": gate_id,
        "archived": False,
        "published": False,
    }


def test_production_candidate_orders_preview_gate_before_root_build() -> None:
    builder = load_builder()
    source = inspect.getsource(builder.main)
    preview_call = source.index("preview_contract = run_production_preview_contract_gate")
    production_build = source.index("run(['npm', 'run', 'build:production']")
    root_archive = source.index("root_archive = WORKING")
    assert preview_call < production_build < root_archive
    assert "'preview_contract': preview_contract" in source
    assert "production build did not clear ephemeral preview contract output" in source
