import asyncio
import sqlite3
from datetime import datetime, timedelta, timezone

import pytest
from sqlalchemy import select, text as sql_text

import main
from main import Database, Event, JobOutbox, JobStatus, JobTask
from static_site_release import (
    StaticSiteBuildClaim,
    StaticSiteSingleFlightDeferred,
    make_request_payload,
)


def _utc(value: datetime) -> datetime:
    return value if value.tzinfo else value.replace(tzinfo=timezone.utc)


def test_static_site_repo_sha_prefers_immutable_image_revision(tmp_path, monkeypatch, caplog):
    image_sha = "b" * 40
    revision_file = tmp_path / ".static-site-repo-sha"
    revision_file.write_text(image_sha + "\n", encoding="utf-8")
    monkeypatch.setenv("STATIC_SITE_IMAGE_REPO_SHA_FILE", str(revision_file))
    monkeypatch.setenv("STATIC_SITE_REPO_SHA", "a" * 40)

    assert main._resolve_static_site_repo_sha() == image_sha
    assert "drift ignored" in caplog.text


def test_static_site_repo_sha_rejects_invalid_image_revision(tmp_path, monkeypatch):
    revision_file = tmp_path / ".static-site-repo-sha"
    revision_file.write_text("not-a-revision\n", encoding="utf-8")
    monkeypatch.setenv("STATIC_SITE_IMAGE_REPO_SHA_FILE", str(revision_file))
    monkeypatch.setenv("STATIC_SITE_REPO_SHA", "a" * 40)

    with pytest.raises(main.StaticSitePermanentError, match="image revision"):
        main._resolve_static_site_repo_sha()


def test_static_site_repo_sha_keeps_legacy_fallback_for_local_tests(tmp_path, monkeypatch):
    monkeypatch.setenv(
        "STATIC_SITE_IMAGE_REPO_SHA_FILE", str(tmp_path / "missing-revision")
    )
    monkeypatch.setenv("STATIC_SITE_REPO_SHA", "c" * 40)

    assert main._resolve_static_site_repo_sha() == "c" * 40


def test_static_site_repo_sha_rejects_legacy_fallback_in_fly(tmp_path, monkeypatch):
    monkeypatch.setenv(
        "STATIC_SITE_IMAGE_REPO_SHA_FILE", str(tmp_path / "missing-revision")
    )
    monkeypatch.setenv("STATIC_SITE_REPO_SHA", "c" * 40)
    monkeypatch.setenv("FLY_APP_NAME", "events-bot-production")

    with pytest.raises(main.StaticSitePermanentError, match="revision is absent"):
        main._resolve_static_site_repo_sha()


def test_static_site_image_source_identity_is_bound_to_repo_sha(
    tmp_path, monkeypatch
):
    import hashlib
    import json

    repo_sha = "d" * 40
    manifest = {
        "schema_version": "static_site_image_source_manifest_v1",
        "repo_sha": repo_sha,
        "source_tree_sha256": "e" * 64,
        "source_file_count": 7,
    }
    manifest_path = tmp_path / "source-manifest.json"
    raw = (json.dumps(manifest, sort_keys=True) + "\n").encode()
    manifest_path.write_bytes(raw)
    monkeypatch.setenv("STATIC_SITE_IMAGE_SOURCE_MANIFEST_FILE", str(manifest_path))

    identity = main._resolve_static_site_image_source_identity(repo_sha)
    assert identity == {
        "manifest_path": str(manifest_path.resolve()),
        "image_source_manifest_sha256": hashlib.sha256(raw).hexdigest(),
        "image_source_tree_sha256": "e" * 64,
    }
    with pytest.raises(main.StaticSitePermanentError, match="repo_sha_mismatch"):
        main._resolve_static_site_image_source_identity("f" * 40)


def test_terminal_snapshot_cleanup_rejects_path_outside_snapshot_root(
    tmp_path, monkeypatch
):
    snapshot_root = tmp_path / "snapshots"
    snapshot_root.mkdir()
    monkeypatch.setenv("STATIC_SITE_SNAPSHOT_DIR", str(snapshot_root))
    fingerprint = "a" * 64
    handoff = {
        "snapshot_path": str(tmp_path / "db.sqlite"),
        "manifest_path": str(tmp_path / "db.manifest.json"),
    }
    payload = {
        "snapshot": {
            "snapshot_id": "snapshot-escape",
            "sqlite_path": handoff["snapshot_path"],
            "manifest_path": handoff["manifest_path"],
            "sha256": "b" * 64,
            "size_bytes": 1,
        },
        "fingerprint_evidence": {"input_fingerprint": fingerprint},
    }
    claim = type("Claim", (), {"input_fingerprint": fingerprint})()

    with pytest.raises(main.StaticSitePermanentError, match="path_escape"):
        main._validated_static_site_terminal_snapshot_cleanup(
            database_path=str(tmp_path / "live" / "db.sqlite"),
            request_payload=payload,
            handoff=handoff,
            claim=claim,
        )


@pytest.mark.asyncio
async def test_strict_terminal_output_cleanup_propagates_failure(monkeypatch):
    def fail_delete(*_args, **_kwargs):
        raise OSError("cleanup failed")

    monkeypatch.setattr(main, "delete_static_site_output", fail_delete)

    with pytest.raises(OSError, match="cleanup failed"):
        await main._delete_terminal_static_site_output_with_policy(
            "production-old-run", strict=True
        )


@pytest.mark.asyncio
async def test_terminal_recovery_rejects_cross_owner_output_identity(monkeypatch):
    fingerprint = "a" * 64
    monkeypatch.setattr(
        main,
        "recoverable_static_site_build",
        lambda *_args, **_kwargs: type(
            "Claim",
            (),
            {
                "claim_token": "exact-claim",
                "run_id": "static-site:production-other-run:legacy",
                "input_fingerprint": fingerprint,
                "effective_date": "2026-08-09",
                "dataset_ref": "owner/exact-input",
            },
        )(),
    )
    handoff = {
        "build_id": "production-old-run",
        "run_id": "static-site:production-other-run:legacy",
        "repo_sha": "b" * 40,
        "candidate_token": "c" * 43,
        "snapshot_path": "/data/static_site_snapshots/snapshot-old.sqlite",
        "manifest_path": "/data/static_site_snapshots/snapshot-old.manifest.json",
        "input_fingerprint": fingerprint,
        "current_datetime": "2026-08-09T12:00:00+02:00",
    }

    with pytest.raises(
        main.StaticSitePermanentError, match="handoff_identity_mismatch"
    ):
        await main._recover_previous_static_site_attempt(
            db=type("Database", (), {"path": "/data/db.sqlite"})(),
            job_id=17,
            request_payload={"remote_handoff": handoff},
            limit=5000,
            current_repo_sha="d" * 40,
            current_source_identity=None,
        )


@pytest.mark.parametrize("callback_terminal, status, matches", [
    (True, "COMPLETE", True),
    (False, "COMPLETE", True),
    (False, "FAILED", True),
    (False, "RUNNING", True),
    (False, "UNKNOWN", True),
    (False, "NOT_FOUND", True),
    (False, "COMPLETE", False),
    (False, "COMPLETE", None),
    (False, "exception", True),
])
@pytest.mark.asyncio
async def test_terminal_remote_recovery_rejects_cross_deploy_then_allows_replacement(
    monkeypatch, callback_terminal, status, matches,
):
    fingerprint = "a" * 64
    calls = []
    monkeypatch.setattr(
        main,
        "recoverable_static_site_build",
        lambda *_args, **_kwargs: type(
            "Claim",
            (),
            {
                "claim_token": "exact-claim",
                "run_id": "static-site:production-old-run:legacy",
                "input_fingerprint": fingerprint,
                "effective_date": "2026-08-09",
                "dataset_ref": "owner/exact-input",
                "remote_status": "done" if callback_terminal else "alive",
                "remote_terminal_at": "2026-08-09T12:30:00Z" if callback_terminal else None,
                "kernel_ref": "owner/exact-kernel",
            },
        )(),
    )

    from video_announce.kaggle_client import KaggleClient
    probes = []

    def source_probe(_self, kernel_ref, expected_sources):
        assert not callback_terminal  # Callback evidence must not invoke Kaggle.
        assert kernel_ref == "owner/exact-kernel" and expected_sources == ["owner/exact-input"]
        probes.append("sources")
        if matches is None:
            raise FileNotFoundError("missing kernel metadata")
        return matches, {"dataset_sources": expected_sources if matches else ["owner/other-input"]}

    def status_probe(_self, kernel_ref):
        assert kernel_ref == "owner/exact-kernel" and matches is True
        probes.append("status")
        if status == "exception":
            raise RuntimeError("status unavailable")
        return {"status": status}

    monkeypatch.setattr(KaggleClient, "__init__", lambda self: None)
    monkeypatch.setattr(KaggleClient, "kernel_has_dataset_sources", source_probe)
    monkeypatch.setattr(KaggleClient, "get_kernel_status", status_probe)

    async def forbidden_subprocess(*_args, **_kwargs):
        raise AssertionError("cross-deploy recovery crossed the subprocess boundary")

    monkeypatch.setattr(asyncio, "create_subprocess_exec", forbidden_subprocess)

    async def reconcile(_db, *, run_id, message):
        calls.append(("reconcile", run_id, message))
        return {"status": "already_terminal", "released_resource_count": 1}

    async def patch(_db, job_id, payload):
        calls.append(("patch", job_id, payload))

    async def delete_output(build_id, *, strict):
        assert strict is True
        calls.append(("delete_output", build_id))
        return 456

    def validate_cleanup(**kwargs):
        calls.append(("validate_cleanup", kwargs))
        return kwargs["handoff"]["snapshot_path"], kwargs["handoff"]["manifest_path"]

    def finish(_path, **kwargs):
        calls.append(("finish", kwargs))

    def delete_snapshot(snapshot_path, manifest_path):
        calls.append(("delete_snapshot", snapshot_path, manifest_path))
        return 123

    import kaggle_status

    monkeypatch.setattr(kaggle_status, "reconcile_kaggle_run_failure_from_host", reconcile)
    monkeypatch.setattr(main, "_patch_static_site_request_payload", patch)
    monkeypatch.setattr(main, "_delete_terminal_static_site_output_with_policy", delete_output)
    monkeypatch.setattr(main, "_validated_static_site_terminal_snapshot_cleanup", validate_cleanup)
    monkeypatch.setattr(main, "finish_static_site_build_claim", finish)
    monkeypatch.setattr(main, "delete_immutable_snapshot", delete_snapshot)
    handoff = {
        "build_id": "production-old-run",
        "run_id": "static-site:production-old-run:legacy",
        "repo_sha": "b" * 40,
        "candidate_token": "c" * 43,
        "snapshot_path": "/data/old.sqlite",
        "manifest_path": "/data/old.manifest.json",
        "input_fingerprint": fingerprint,
        "current_datetime": "2026-08-09T12:00:00+02:00",
    }

    recovery = main._recover_previous_static_site_attempt(
        db=type("Database", (), {"path": "/data/db.sqlite"})(),
        job_id=17,
        request_payload={
            "remote_handoff": handoff,
            "snapshot": {"snapshot_id": "snapshot-old"},
            "fingerprint_evidence": {"input_fingerprint": fingerprint},
        },
        limit=5000,
        current_repo_sha="d" * 40,
        current_source_identity=None,
    )

    if not callback_terminal and (matches is not True or status not in {"COMPLETE", "FAILED"}):
        with pytest.raises(StaticSiteSingleFlightDeferred, match="terminal_evidence_pending"):
            await recovery
        assert calls == []  # No reconcile, deletion, finish or payload mutation.
    else:
        assert await recovery == (False, None)
    assert probes == ([] if callback_terminal else ["sources", "status"] if matches else ["sources"])
    if not calls:
        return
    assert [call[0] for call in calls] == [
        "reconcile",
        "validate_cleanup",
        "delete_snapshot",
        "delete_output",
        "patch",
        "finish",
        "patch",
    ]
    assert calls[5][1]["claim_token"] == "exact-claim"
    assert calls[5][1]["success"] is False
    assert calls[6][2]["remote_handoff"] is None
    assert calls[6][2]["remote_recovery"]["reason"] == (
        "static_site_recovery_cross_deploy_repo_sha_mismatch"
    )


@pytest.mark.asyncio
async def test_live_remote_recovery_cross_deploy_stays_single_flight(
    monkeypatch,
):
    fingerprint = "a" * 64
    monkeypatch.setattr(
        main,
        "recoverable_static_site_build",
        lambda *_args, **_kwargs: type(
            "Claim",
            (),
            {
                "claim_token": "exact-claim",
                "run_id": "static-site:production-old-run:legacy",
                "input_fingerprint": fingerprint,
                "effective_date": "2026-08-09",
                "dataset_ref": "owner/exact-input",
                "remote_status": "running",
                "remote_terminal_at": None,
            },
        )(),
    )

    handoff = {
        "build_id": "production-old-run",
        "run_id": "static-site:production-old-run:legacy",
        "repo_sha": "b" * 40,
        "candidate_token": "c" * 43,
        "snapshot_path": "/data/old.sqlite",
        "manifest_path": "/data/old.manifest.json",
        "input_fingerprint": fingerprint,
        "current_datetime": "2026-08-09T12:00:00+02:00",
    }

    with pytest.raises(
        StaticSiteSingleFlightDeferred,
        match="terminal_evidence_pending",
    ):
        await main._recover_previous_static_site_attempt(
            db=type("Database", (), {"path": "/data/db.sqlite"})(),
            job_id=17,
            request_payload={"remote_handoff": handoff},
            limit=5000,
            current_repo_sha="d" * 40,
            current_source_identity=None,
        )


async def _seed_failed_static_build(
    db: Database,
    *,
    payload: dict,
    active_claim_matches: bool,
) -> int:
    now = datetime.now(timezone.utc)
    async with db.get_session() as session:
        job = JobOutbox(
            event_id=0,
            task=JobTask.static_site_build,
            payload=payload,
            status=JobStatus.error,
            coalesce_key="static_site_build:prod",
            updated_at=now,
            next_run_at=now,
        )
        session.add(job)
        await session.commit()
        await session.refresh(job)
        job_id = int(job.id)
    with sqlite3.connect(db.path) as connection:
        connection.execute(
            """
            INSERT OR REPLACE INTO static_site_build_state(
                release_channel, schema_version, active_job_id, active_run_id,
                active_claim_token, updated_at
            ) VALUES('secret_preview', 'static_site_build_state_v1', ?, ?, ?, ?)
            """,
            (
                job_id if active_claim_matches else job_id + 1,
                "static-site:recoverable-run",
                "recoverable-claim",
                now.isoformat(),
            ),
        )
    return job_id


@pytest.mark.asyncio
async def test_requeue_preserves_remote_handoff_for_exact_active_claim(tmp_path):
    db = Database(str(tmp_path / "db.sqlite"))
    await db.init()
    failed_payload = make_request_payload(
        reason="remote push", event_ids=[11], correlation_id="remote-run"
    )
    failed_payload["remote_handoff"] = {
        "run_id": "static-site:recoverable-run",
        "kernel_ref": "owner/static-site-builder",
        "dataset_ref": "owner/static-site-input",
    }
    failed_payload["snapshot"] = {
        "sqlite_path": "/immutable/input.sqlite",
        "manifest_path": "/immutable/input.manifest.json",
    }
    job_id = await _seed_failed_static_build(
        db, payload=failed_payload, active_claim_matches=True
    )
    incoming = make_request_payload(
        reason="startup catchup", event_ids=[12], correlation_id="startup"
    )

    before = datetime.now(timezone.utc)
    action = await main.enqueue_job(
        db,
        12,
        JobTask.static_site_build,
        payload=incoming,
        coalesce_key="static_site_build:prod",
        next_run_at=datetime.now(timezone.utc),
    )

    assert action == "requeued"
    async with db.get_session() as session:
        row = await session.get(JobOutbox, job_id)
    assert row is not None
    assert row.status == JobStatus.pending
    assert row.payload["remote_handoff"] == failed_payload["remote_handoff"]
    assert row.payload["snapshot"] == failed_payload["snapshot"]
    assert row.payload["event_ids"] == [11, 12]
    assert row.payload["reasons"] == ["remote push", "startup catchup"]
    assert _utc(row.next_run_at) >= before
    assert _utc(row.next_run_at) <= datetime.now(timezone.utc)


@pytest.mark.asyncio
@pytest.mark.parametrize('profile', ['related-only', 'production-candidate'])
async def test_smart_update_does_not_debounce_exact_pending_remote_recovery(tmp_path, monkeypatch, profile):
    monkeypatch.setenv('STATIC_SITE_BUILD_PROFILE', profile)
    db = Database(str(tmp_path / "db.sqlite"))
    await db.init()
    now = datetime.now(timezone.utc)
    recovery_payload = make_request_payload(
        reason="recover terminal output", event_ids=[31], correlation_id="remote-run"
    )
    recovery_payload["remote_handoff"] = {
        "run_id": "static-site:recoverable-run",
        "kernel_ref": "owner/static-site-builder",
    }
    async with db.get_session() as session:
        row = JobOutbox(
            event_id=31,
            task=JobTask.static_site_build,
            payload=recovery_payload,
            status=JobStatus.pending,
            coalesce_key="static_site_build:prod",
            updated_at=now,
            next_run_at=now + timedelta(minutes=15),
        )
        session.add(row)
        await session.commit()
        await session.refresh(row)
        job_id = int(row.id)
    with sqlite3.connect(db.path) as connection:
        connection.execute(
            """
            INSERT OR REPLACE INTO static_site_build_state(
                release_channel, schema_version, active_job_id, active_run_id,
                active_claim_token, updated_at
            ) VALUES('secret_preview', 'static_site_build_state_v1', ?, ?, ?, ?)
            """,
            (job_id, "static-site:recoverable-run", "recoverable-claim", now.isoformat()),
        )

    effect_at = now + timedelta(seconds=5)
    action = await main.enqueue_job(
        db,
        32,
        JobTask.static_site_build,
        payload=make_request_payload(
            reason="new Smart Update effect",
            event_ids=[32],
            effect_at=effect_at,
            trigger="smart_update",
        ),
        coalesce_key="static_site_build:prod",
        next_run_at=effect_at + timedelta(minutes=15),
    )

    async with db.get_session() as session:
        recovered = await session.get(JobOutbox, job_id)
        followup = (await session.execute(select(JobOutbox).where(JobOutbox.id != job_id, JobOutbox.task == JobTask.static_site_build))).scalar_one_or_none()
    assert recovered is not None
    assert recovered.payload["remote_handoff"] == recovery_payload["remote_handoff"]
    if profile == "production-candidate":
        assert action == "merged"
        assert recovered.payload["event_ids"] == [31]
        assert followup is not None and followup.payload["event_ids"] == [32]
        assert followup.status == JobStatus.pending
        assert _utc(followup.next_run_at) == effect_at + timedelta(minutes=15)
    else:
        assert action == "merged-rearmed"
        assert followup is None
        assert recovered.payload["event_ids"] == [31, 32]
        assert _utc(recovered.next_run_at) <= datetime.now(timezone.utc)
    await db.close()


@pytest.mark.asyncio
async def test_requeue_drops_stale_handoff_without_exact_active_claim(tmp_path):
    db = Database(str(tmp_path / "db.sqlite"))
    await db.init()
    failed_payload = make_request_payload(
        reason="old failed build", event_ids=[21], correlation_id="old-run"
    )
    failed_payload["remote_handoff"] = {
        "run_id": "static-site:stale-run",
        "kernel_ref": "owner/stale-kernel",
    }
    failed_payload["snapshot"] = {"sqlite_path": "/stale/input.sqlite"}
    job_id = await _seed_failed_static_build(
        db, payload=failed_payload, active_claim_matches=False
    )
    incoming = make_request_payload(
        reason="operator replacement", event_ids=[22], correlation_id="operator"
    )

    action = await main.enqueue_job(
        db,
        22,
        JobTask.static_site_build,
        payload=incoming,
        coalesce_key="static_site_build:prod",
        next_run_at=datetime.now(timezone.utc),
    )

    assert action == "requeued"
    async with db.get_session() as session:
        row = await session.get(JobOutbox, job_id)
    assert row is not None
    assert row.status == JobStatus.pending
    assert "remote_handoff" not in row.payload
    assert "snapshot" not in row.payload
    assert row.payload["event_ids"] == [22]
    assert row.payload["reasons"] == ["operator replacement"]


@pytest.mark.asyncio
async def test_active_error_recovery_runs_before_newer_pending_followup(
    tmp_path, monkeypatch
):
    db = Database(str(tmp_path / "db.sqlite"))
    await db.init()
    now = datetime.now(timezone.utc)
    async with db.get_session() as session:
        event = Event(
            title="Future event",
            description="Description",
            date="2026-08-01",
            time="18:00",
            location_name="Venue",
            source_text="source",
        )
        session.add(event)
        await session.commit()
        await session.refresh(event)
        active = JobOutbox(
            event_id=event.id,
            task=JobTask.static_site_build,
            payload=make_request_payload(reason="recover active run"),
            status=JobStatus.error,
            coalesce_key="static_site_build:prod",
            updated_at=now,
            next_run_at=now - timedelta(seconds=1),
        )
        session.add(active)
        await session.commit()
        await session.refresh(active)
        followup = JobOutbox(
            event_id=event.id,
            task=JobTask.static_site_build,
            payload=make_request_payload(reason="new Smart Update effect"),
            status=JobStatus.pending,
            coalesce_key="static_site_build:prod",
            updated_at=now,
            next_run_at=now + timedelta(minutes=10),
        )
        session.add(followup)
        await session.commit()
        active_id = int(active.id)
        followup_id = int(followup.id)
    with sqlite3.connect(db.path) as connection:
        connection.execute(
            """
            INSERT OR REPLACE INTO static_site_build_state(
                release_channel, schema_version, active_job_id, active_run_id,
                active_claim_token, updated_at
            ) VALUES('secret_preview', 'static_site_build_state_v1', ?, ?, ?, ?)
            """,
            (active_id, "static-site:active-recovery", "claim", now.isoformat()),
        )

    calls: list[int] = []

    async def recover(event_id, _db, _bot):
        calls.append(event_id)
        return False

    monkeypatch.setitem(main.JOB_HANDLERS, "static_site_build", recover)
    processed = await main._run_due_jobs_once(
        db, None, allowed_tasks={JobTask.static_site_build}
    )

    assert processed == 1
    assert calls == [event.id]
    async with db.get_session() as session:
        recovered = await session.get(JobOutbox, active_id)
        pending = await session.get(JobOutbox, followup_id)
    assert recovered is not None and recovered.status == JobStatus.done
    assert recovered.last_error is None
    assert pending is not None and pending.status == JobStatus.pending


@pytest.mark.asyncio
async def test_static_build_running_owner_gets_one_deferred_followup(tmp_path):
    db = Database(str(tmp_path / "db.sqlite"))
    await db.init()
    now = datetime.now(timezone.utc)
    async with db.get_session() as session:
        event = Event(
            title="Future event",
            description="Description",
            date="2026-08-01",
            time="18:00",
            location_name="Venue",
            source_text="source",
        )
        session.add(event)
        await session.commit()
        await session.refresh(event)
        session.add(
            JobOutbox(
                event_id=event.id,
                task=JobTask.static_site_build,
                status=JobStatus.running,
                coalesce_key="static_site_build:prod",
                updated_at=now - timedelta(minutes=20),
                next_run_at=now - timedelta(minutes=20),
            )
        )
        await session.commit()

    first_run_at = now + timedelta(minutes=15)
    action = await main.enqueue_job(
        db,
        event.id,
        JobTask.static_site_build,
        payload={"reason": "smart_update", "event_id": event.id},
        coalesce_key="static_site_build:prod",
        next_run_at=first_run_at,
    )
    assert action == "merged"

    async with db.get_session() as session:
        jobs = (await session.execute(select(JobOutbox).order_by(JobOutbox.id))).scalars().all()

    assert [job.status for job in jobs] == [JobStatus.running, JobStatus.pending]
    assert jobs[1].coalesce_key == "static_site_build:prod"
    assert _utc(jobs[1].next_run_at) >= first_run_at


@pytest.mark.asyncio
async def test_static_claim_lost_defers_followup_instead_of_hot_spinning(
    tmp_path, monkeypatch
):
    db = Database(str(tmp_path / "claim-lost.sqlite"))
    await db.init()
    now = datetime.now(timezone.utc)
    async with db.get_session() as session:
        owner_event = Event(
            title="Owner",
            description="Description",
            date="2026-08-01",
            time="18:00",
            location_name="Venue",
            source_text="source",
        )
        followup_event = Event(
            title="Follow-up",
            description="Description",
            date="2026-08-02",
            time="18:00",
            location_name="Venue",
            source_text="source",
        )
        session.add_all([owner_event, followup_event])
        await session.commit()
        await session.refresh(owner_event)
        await session.refresh(followup_event)
        session.add_all(
            [
                JobOutbox(
                    event_id=owner_event.id,
                    task=JobTask.static_site_build,
                    payload=make_request_payload(reason="active owner"),
                    status=JobStatus.running,
                    coalesce_key="static_site_build:owner",
                    updated_at=now,
                    next_run_at=now,
                ),
                JobOutbox(
                    event_id=followup_event.id,
                    task=JobTask.static_site_build,
                    payload=make_request_payload(reason="new Smart Update"),
                    status=JobStatus.pending,
                    coalesce_key="static_site_build:prod",
                    updated_at=now,
                    next_run_at=now - timedelta(seconds=1),
                ),
            ]
        )
        await session.commit()

    calls = 0

    async def forbidden_handler(*_args):
        nonlocal calls
        calls += 1
        return False

    monkeypatch.setenv("STATIC_SITE_CLAIM_RETRY_SECONDS", "30")
    monkeypatch.setitem(main.JOB_HANDLERS, "static_site_build", forbidden_handler)
    before = datetime.now(timezone.utc)
    assert await main._run_due_jobs_once(
        db, None, allowed_tasks={JobTask.static_site_build}
    ) == 0
    assert await main._run_due_jobs_once(
        db, None, allowed_tasks={JobTask.static_site_build}
    ) == 0
    async with db.get_session() as session:
        followup = (
            await session.execute(
                select(JobOutbox)
                .where(JobOutbox.coalesce_key == "static_site_build:prod")
            )
        ).scalar_one()
    assert followup.status == JobStatus.pending
    assert followup.attempts == 0
    assert followup.last_error == "waiting_for_static_site_owner"
    assert _utc(followup.next_run_at) >= before + timedelta(seconds=29)
    assert calls == 0
    await db.close()


@pytest.mark.asyncio
async def test_static_pre_handoff_orphan_recovers_before_full_runtime_budget(
    tmp_path, monkeypatch
):
    db = Database(str(tmp_path / "pre-handoff-orphan.sqlite"))
    await db.init()
    now = datetime.now(timezone.utc)
    async with db.get_session() as session:
        owner_event = Event(
            title="Orphan owner",
            description="Description",
            date="2026-08-01",
            time="18:00",
            location_name="Venue",
            source_text="source",
        )
        followup_event = Event(
            title="Catch-up",
            description="Description",
            date="2026-08-02",
            time="18:00",
            location_name="Venue",
            source_text="source",
        )
        session.add_all([owner_event, followup_event])
        await session.commit()
        await session.refresh(owner_event)
        await session.refresh(followup_event)
        owner = JobOutbox(
            event_id=owner_event.id,
            task=JobTask.static_site_build,
            payload=make_request_payload(reason="interrupted before handoff"),
            status=JobStatus.running,
            coalesce_key="static_site_build:prod",
            updated_at=now - timedelta(minutes=11),
            next_run_at=now - timedelta(minutes=11),
        )
        session.add(owner)
        await session.commit()
        await session.refresh(owner)
        owner_id = int(owner.id)
        followup = JobOutbox(
            event_id=followup_event.id,
            task=JobTask.static_site_build,
            payload=make_request_payload(reason="current Smart Update"),
            status=JobStatus.pending,
            coalesce_key="static_site_build:prod",
            updated_at=now,
            next_run_at=now - timedelta(seconds=1),
        )
        session.add(followup)
        await session.commit()

    calls: list[int] = []

    async def handler(event_id, _db, _bot):
        calls.append(event_id)
        return False

    monkeypatch.setenv("STATIC_SITE_PRE_HANDOFF_STALE_SECONDS", "600")
    monkeypatch.setitem(main.JOB_HANDLERS, "static_site_build", handler)
    assert await main._run_due_jobs_once(
        db, None, allowed_tasks={JobTask.static_site_build}
    ) == 1
    async with db.get_session() as session:
        rows = (
            await session.execute(select(JobOutbox).order_by(JobOutbox.id))
        ).scalars().all()
    assert rows[0].id == owner_id
    assert rows[0].status == JobStatus.error
    assert rows[0].last_error == "stale"
    assert rows[1].status == JobStatus.done
    assert calls == [followup_event.id]
    await db.close()


@pytest.mark.asyncio
async def test_terminal_remote_owner_is_rearmed_before_followup_claim(
    tmp_path, monkeypatch
):
    db = Database(str(tmp_path / "terminal-owner.sqlite"))
    await db.init()
    now = datetime.now(timezone.utc)
    async with db.get_session() as session:
        owner_event = Event(
            title="Terminal owner",
            description="Description",
            date="2026-08-01",
            time="18:00",
            location_name="Venue",
            source_text="source",
        )
        followup_event = Event(
            title="Follow-up",
            description="Description",
            date="2026-08-02",
            time="18:00",
            location_name="Venue",
            source_text="source",
        )
        session.add_all([owner_event, followup_event])
        await session.commit()
        await session.refresh(owner_event)
        await session.refresh(followup_event)
        owner = JobOutbox(
            event_id=owner_event.id,
            task=JobTask.static_site_build,
            payload=make_request_payload(reason="remote owner"),
            status=JobStatus.running,
            coalesce_key="static_site_build:prod",
            updated_at=now,
            next_run_at=now,
        )
        session.add(owner)
        await session.commit()
        await session.refresh(owner)
        owner_id = int(owner.id)
        followup = JobOutbox(
            event_id=followup_event.id,
            task=JobTask.static_site_build,
            payload=make_request_payload(reason="new Smart Update"),
            status=JobStatus.pending,
            coalesce_key="static_site_build:prod",
            updated_at=now,
            next_run_at=now - timedelta(seconds=1),
        )
        session.add(followup)
        await session.commit()

    fingerprint = "a" * 64
    claim = main.claim_static_site_build(
        db.path,
        job_id=owner_id,
        run_id="static-site:terminal-owner",
        input_fingerprint=fingerprint,
        effective_date="2026-08-01",
        request_watermark="watermark",
        now=now,
    )
    assert claim.action == "claimed"
    async with db.get_session() as session:
        owner = await session.get(JobOutbox, owner_id)
        owner.payload = {
            **dict(owner.payload or {}),
            "remote_handoff": {
                "build_id": "production-secret-terminal-owner",
                "run_id": "static-site:terminal-owner",
                "repo_sha": "b" * 40,
                "candidate_token": "candidate-token",
                "snapshot_path": str(tmp_path / "snapshot.sqlite"),
                "manifest_path": str(tmp_path / "snapshot.manifest.json"),
                "input_fingerprint": fingerprint,
                "current_datetime": "2026-08-01T02:00:00+02:00",
            },
        }
        await session.execute(
            sql_text(
                """
                INSERT INTO kaggle_run_ledger(
                    run_id, kind, status, token_hash, progress_json,
                    created_at, updated_at, terminal_at
                ) VALUES(
                    'static-site:terminal-owner', 'static_site_builder', 'failed',
                    'token-hash', '{}', :created_at, :updated_at, :terminal_at
                )
                """
            ),
            {
                "created_at": now.isoformat(),
                "updated_at": now.isoformat(),
                "terminal_at": now.isoformat(),
            },
        )
        await session.commit()

    calls: list[int] = []

    async def handler(event_id, _db, _bot):
        calls.append(event_id)
        return False

    monkeypatch.setitem(main.JOB_HANDLERS, "static_site_build", handler)
    assert await main._run_due_jobs_once(
        db, None, allowed_tasks={JobTask.static_site_build}
    ) == 2
    async with db.get_session() as session:
        rows = (
            await session.execute(
                select(JobOutbox).where(JobOutbox.task == JobTask.static_site_build).order_by(JobOutbox.id)
            )
        ).scalars().all()
    assert rows[0].status == JobStatus.done
    assert rows[1].status == JobStatus.done
    assert calls == [owner_event.id, followup_event.id]
    await db.close()


@pytest.mark.asyncio
async def test_static_build_pending_debounce_moves_to_fifteen_minutes_after_latest_update(tmp_path):
    db = Database(str(tmp_path / "db.sqlite"))
    await db.init()
    async with db.get_session() as session:
        event = Event(
            title="Future event",
            description="Description",
            date="2026-08-01",
            time="18:00",
            location_name="Venue",
            source_text="source",
        )
        session.add(event)
        await session.commit()
        await session.refresh(event)

    first_run_at = datetime.now(timezone.utc) + timedelta(minutes=15)
    await main.enqueue_job(
        db,
        event.id,
        JobTask.static_site_build,
        coalesce_key="static_site_build:prod",
        next_run_at=first_run_at,
    )
    latest_run_at = first_run_at + timedelta(minutes=5)
    action = await main.enqueue_job(
        db,
        event.id,
        JobTask.static_site_build,
        coalesce_key="static_site_build:prod",
        next_run_at=latest_run_at,
    )
    assert action == "merged-rearmed"

    async with db.get_session() as session:
        jobs = (await session.execute(select(JobOutbox))).scalars().all()

    assert len(jobs) == 1
    assert jobs[0].status == JobStatus.pending
    assert _utc(jobs[0].next_run_at) >= latest_run_at


@pytest.mark.asyncio
async def test_static_build_concurrent_enqueues_create_one_pending_row(tmp_path):
    db = Database(str(tmp_path / "db.sqlite"))
    await db.init()
    run_at = datetime.now(timezone.utc) + timedelta(minutes=15)
    actions = await asyncio.gather(
        *(
            main.enqueue_job(
                db,
                event_id,
                JobTask.static_site_build,
                payload={"trigger": "smart_update", "event_ids": [event_id]},
                coalesce_key="static_site_build:prod",
                next_run_at=run_at + timedelta(seconds=event_id),
            )
            for event_id in range(1, 17)
        )
    )
    assert actions.count("new") == 1
    async with db.get_session() as session:
        jobs = (
            await session.execute(
                select(JobOutbox).where(JobOutbox.coalesce_key == "static_site_build:prod")
            )
        ).scalars().all()
    assert len(jobs) == 1
    assert jobs[0].status == JobStatus.pending
    assert jobs[0].payload["event_ids"] == list(range(1, 17))


@pytest.mark.asyncio
async def test_static_build_noop_gate_performs_zero_kaggle_push(tmp_path, monkeypatch):
    db = Database(str(tmp_path / "db.sqlite"))
    await db.init()
    payload = make_request_payload(reason="default manual", trigger="operator_request")
    async with db.get_session() as session:
        session.add(
            JobOutbox(
                event_id=0,
                task=JobTask.static_site_build,
                payload=payload,
                status=JobStatus.running,
                coalesce_key="static_site_build:prod",
                updated_at=datetime.now(timezone.utc),
                next_run_at=datetime.now(timezone.utc),
            )
        )
        await session.commit()
    monkeypatch.setenv("ENABLE_STATIC_SITE_KAGGLE_BUILDER", "1")
    monkeypatch.setenv("STATIC_SITE_REPO_SHA", "a" * 40)
    monkeypatch.setenv("STATIC_SITE_SNAPSHOT_DIR", str(tmp_path / "snapshots"))
    monkeypatch.delenv("STATIC_SITE_REQUIRE_VECTOR_BARRIER", raising=False)
    monkeypatch.setattr(
        main,
        "claim_static_site_build",
        lambda *_args, **kwargs: StaticSiteBuildClaim(
            action="noop",
            input_fingerprint=kwargs["input_fingerprint"],
            previous_run_id="run-previous",
        ),
    )

    async def forbidden_push(*_args, **_kwargs):
        raise AssertionError("no-op crossed the Kaggle push boundary")

    monkeypatch.setattr(asyncio, "create_subprocess_exec", forbidden_push)
    result = await main.job_static_site_build_kaggle(0, db, None)
    assert result is False
    async with db.get_session() as session:
        row = (
            await session.execute(select(JobOutbox).where(JobOutbox.task == JobTask.static_site_build))
        ).scalar_one()
    assert row.payload["build_receipt"]["status"] == "noop"
    assert row.payload["build_receipt"]["kaggle_push_count"] == 0


@pytest.mark.asyncio
async def test_changed_followup_blocked_by_single_flight_is_retained_then_runs(tmp_path, monkeypatch):
    db = Database(str(tmp_path / "db.sqlite"))
    await db.init()
    payload = make_request_payload(reason="changed public input", event_ids=[77])
    async with db.get_session() as session:
        session.add(
            JobOutbox(
                event_id=77,
                task=JobTask.static_site_build,
                payload=payload,
                status=JobStatus.pending,
                coalesce_key="static_site_build:prod",
                updated_at=datetime.now(timezone.utc),
                next_run_at=datetime.now(timezone.utc),
            )
        )
        await session.commit()
    calls = 0

    async def fake_handler(_event_id, _db, _bot):
        nonlocal calls
        calls += 1
        if calls == 1:
            raise StaticSiteSingleFlightDeferred("active remote run")
        return False

    monkeypatch.setitem(main.JOB_HANDLERS, "static_site_build", fake_handler)
    assert await main._run_due_jobs_once(
        db, None, allowed_tasks={JobTask.static_site_build}
    ) == 1
    async with db.get_session() as session:
        row = (
            await session.execute(select(JobOutbox).where(JobOutbox.task == JobTask.static_site_build))
        ).scalar_one()
        assert row.status == JobStatus.pending
        assert row.attempts == 0
        assert row.payload == payload
        row.next_run_at = datetime.now(timezone.utc) - timedelta(seconds=1)
        session.add(row)
        await session.commit()
    assert await main._run_due_jobs_once(
        db, None, allowed_tasks={JobTask.static_site_build}
    ) == 1
    async with db.get_session() as session:
        row = (
            await session.execute(select(JobOutbox).where(JobOutbox.task == JobTask.static_site_build))
        ).scalar_one()
    assert row.status == JobStatus.done
    assert calls == 2


@pytest.mark.asyncio
async def test_startup_calendar_catchup_enqueues_without_smart_update(monkeypatch):
    import scheduling

    calls = []

    async def enqueue(db, **kwargs):
        calls.append((db, kwargs))
        return "new"

    monkeypatch.setenv("ENABLE_STATIC_SITE_KAGGLE_BUILDER", "1")
    monkeypatch.setattr(
        scheduling,
        "get_running_main",
        lambda: type("MainStub", (), {"enqueue_static_site_build_request": staticmethod(enqueue)})(),
    )
    marker = object()
    assert await scheduling._enqueue_static_site_calendar_refresh(
        marker, trigger="startup_catchup"
    ) is True
    assert calls[0][0] is marker
    assert calls[0][1]["trigger"] == "startup_catchup"
    assert calls[0][1]["delay_seconds"] == 0

@pytest.mark.asyncio
async def test_smart_update_rearms_exactly_latest_effect_plus_fifteen_after_old_immediate(tmp_path):
    db = Database(str(tmp_path / "mixed-trigger.sqlite"))
    await db.init()
    now = datetime.now(timezone.utc)
    operator = make_request_payload(
        reason="operator", event_ids=[1], effect_at=now, trigger="operator_request"
    )
    await main.enqueue_job(
        db,
        1,
        JobTask.static_site_build,
        payload=operator,
        coalesce_key="static_site_build:prod",
        next_run_at=now,
    )
    latest = now + timedelta(seconds=3)
    smart = make_request_payload(
        reason="smart", event_ids=[2], effect_at=latest, trigger="smart_update"
    )
    action = await main.enqueue_job(
        db,
        2,
        JobTask.static_site_build,
        payload=smart,
        coalesce_key="static_site_build:prod",
        next_run_at=latest + timedelta(minutes=15),
    )

    assert action == "merged-rearmed"
    async with db.get_session() as session:
        row = (await session.execute(select(JobOutbox))).scalar_one()
    assert _utc(row.next_run_at) == latest + timedelta(minutes=15)
    # Evidence remains merged, but it no longer drives the scheduling decision.
    assert row.payload["trigger"] == "operator_request"
    assert row.payload["latest_effect_at"] == latest.isoformat().replace("+00:00", "Z")
    await db.close()


@pytest.mark.asyncio
async def test_concurrent_smart_updates_keep_one_row_at_latest_effect_plus_fifteen(tmp_path):
    db = Database(str(tmp_path / "concurrent-trailing.sqlite"))
    await db.init()
    base = datetime.now(timezone.utc)

    async def enqueue(offset: int):
        effect = base + timedelta(seconds=offset)
        return await main.enqueue_job(
            db,
            offset + 1,
            JobTask.static_site_build,
            payload=make_request_payload(
                reason=f"smart-{offset}",
                event_ids=[offset + 1],
                effect_at=effect,
                trigger="smart_update",
            ),
            coalesce_key="static_site_build:prod",
            next_run_at=effect + timedelta(minutes=15),
        )

    await asyncio.gather(*(enqueue(offset) for offset in range(8)))
    async with db.get_session() as session:
        rows = (await session.execute(select(JobOutbox))).scalars().all()
    assert len(rows) == 1
    assert rows[0].status == JobStatus.pending
    assert _utc(rows[0].next_run_at) == base + timedelta(seconds=7, minutes=15)
    assert rows[0].payload["event_ids"] == list(range(1, 9))
    await db.close()


@pytest.mark.asyncio
async def test_immediate_override_pulls_running_followup_forward_then_smart_rearms(tmp_path):
    db = Database(str(tmp_path / "running-mixed.sqlite"))
    await db.init()
    now = datetime.now(timezone.utc)
    async with db.get_session() as session:
        session.add(
            JobOutbox(
                event_id=1,
                task=JobTask.static_site_build,
                payload=make_request_payload(reason="owner"),
                status=JobStatus.running,
                coalesce_key="static_site_build:prod",
                updated_at=now,
                next_run_at=now,
            )
        )
        await session.commit()

    effect = now + timedelta(seconds=2)
    smart = make_request_payload(
        reason="smart", event_ids=[2], effect_at=effect, trigger="smart_update"
    )
    await main.enqueue_job(
        db, 2, JobTask.static_site_build, payload=smart,
        coalesce_key="static_site_build:prod",
        next_run_at=effect + timedelta(minutes=15),
    )
    immediate_at = now + timedelta(seconds=4)
    operator = make_request_payload(
        reason="operator", event_ids=[3], effect_at=immediate_at, trigger="operator_request"
    )
    await main.enqueue_job(
        db, 3, JobTask.static_site_build, payload=operator,
        coalesce_key="static_site_build:prod", next_run_at=immediate_at,
    )
    latest = now + timedelta(seconds=6)
    final_smart = make_request_payload(
        reason="smart-latest", event_ids=[4], effect_at=latest, trigger="smart_update"
    )
    await main.enqueue_job(
        db, 4, JobTask.static_site_build, payload=final_smart,
        coalesce_key="static_site_build:prod",
        next_run_at=latest + timedelta(minutes=15),
    )

    async with db.get_session() as session:
        rows = (await session.execute(select(JobOutbox).order_by(JobOutbox.id))).scalars().all()
    assert [row.status for row in rows] == [JobStatus.running, JobStatus.pending]
    assert _utc(rows[1].next_run_at) == latest + timedelta(minutes=15)
    assert rows[1].payload["event_ids"] == [2, 3, 4]
    await db.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("returncode", [0, 75])
async def test_related_cross_release_recovery_uses_original_run_without_push(monkeypatch, returncode):
    from types import SimpleNamespace
    from unittest.mock import AsyncMock
    old_sha, fingerprint = "a" * 40, "b" * 64
    run_id = "static-site:production-original:run"
    handoff = dict(build_id="production-original", run_id=run_id, repo_sha=old_sha,
        candidate_token="c" * 43, snapshot_path="/data/original.sqlite",
        manifest_path="/data/original.manifest.json", input_fingerprint=fingerprint,
        current_datetime="2026-11-15T08:32:00+02:00", profile="related-only")
    claim = SimpleNamespace(run_id=run_id, input_fingerprint=fingerprint,
        dataset_ref="owner/original-input", effective_date="2026-11-15", claim_token="original",
        remote_status="alive", remote_terminal_at=None)
    monkeypatch.setenv("STATIC_SITE_BUILD_PROFILE", "related-only")
    monkeypatch.setattr(main, "recoverable_static_site_build", lambda *a, **kw: claim)
    monkeypatch.setattr(main, "validate_snapshot", lambda *a: SimpleNamespace(
        snapshot_id="original", sha256="d" * 64, size_bytes=1))
    commands = []
    async def launch(*args, **kwargs):
        commands.append(args)
        async def communicate(): return b"", None
        return SimpleNamespace(returncode=returncode, communicate=communicate)
    monkeypatch.setattr(main.asyncio, "create_subprocess_exec", launch)
    finish = AsyncMock(return_value=True)
    monkeypatch.setattr(main, "_finish_static_site_candidate", finish)
    recovery = main._recover_previous_static_site_attempt(
        db=SimpleNamespace(path="/data/db.sqlite"), job_id=12,
        request_payload={"remote_handoff": handoff}, limit=5000,
        current_repo_sha="e" * 40, current_source_identity={
            "manifest_path": "/app/current-manifest.json",
            "image_source_manifest_sha256": "f" * 64,
            "image_source_tree_sha256": "1" * 64})
    if returncode == 75:
        with pytest.raises(StaticSiteSingleFlightDeferred, match="remote_recovery_live"):
            await recovery
        finish.assert_not_awaited()
    else:
        assert await recovery == (True, True)
        assert finish.await_args.kwargs["repo_sha"] == old_sha
    assert len(commands) == 1
    command = commands[0]
    assert "--adopt-existing" in command
    assert command[command.index("--repo-sha") + 1] == old_sha
    assert command[command.index("--expected-dataset-ref") + 1] == "owner/original-input"
    assert "--image-source-manifest" not in command


@pytest.mark.asyncio
@pytest.mark.parametrize('ledger_status,heartbeat_age,orphan_age,owner_running,expected_admitted', [
    ('alive', 0, 660, False, True),  # A different live run cannot protect the orphan.
    ('alive', 0, 660, True, False),  # The actual durable owner keeps its live lease.
    ('complete', 0, 660, False, True),    # Durable terminal unblocks stale cleanup.
    ('alive', 7300, 660, False, True),    # Expired remote liveness also allows ordinary stale cleanup.
    ('complete', 0, 300, False, False),   # Existing pre-handoff grace still applies.
])
async def test_durable_owner_admission_past_foreign_pre_handoff_orphan(
        tmp_path, monkeypatch, ledger_status, heartbeat_age, orphan_age, owner_running, expected_admitted):
    monkeypatch.setenv('STATIC_SITE_PRE_HANDOFF_STALE_SECONDS', '600')
    monkeypatch.setattr(main, '_vk_captcha_needed', False)
    db = main.Database(str(tmp_path / 'local.sqlite'))
    await db.init()
    now = datetime.now(timezone.utc)
    calls = []
    try:
        async with db.get_session() as session:
            events = [main.Event(title=label, description='facts', source_text='facts',
                date='2099-01-01', time='19:00', location_name='Venue')
                for label in ('Durable remote owner', 'Foreign pre-handoff row')]
            session.add_all(events)
            await session.commit()
            for event in events:
                await session.refresh(event)
            owner = main.JobOutbox(event_id=events[0].id, task=main.JobTask.static_site_build,
                payload={'trigger': 'operator_request'},
                status=main.JobStatus.running if owner_running else main.JobStatus.pending,
                coalesce_key='static_site_build:prod',
                updated_at=now-timedelta(hours=5) if owner_running else now,
                next_run_at=now-timedelta(seconds=1))
            orphan = main.JobOutbox(event_id=events[1].id, task=main.JobTask.static_site_build,
                payload={'trigger': 'smart_update'}, status=main.JobStatus.running,
                coalesce_key='static_site_build:prod', attempts=0,
                last_error='static_site_single_flight_busy:offline-old-run',
                updated_at=now-timedelta(seconds=orphan_age),
                next_run_at=now-timedelta(seconds=orphan_age))
            session.add_all([owner, orphan])
            await session.commit()
            await session.refresh(owner)
            await session.refresh(orphan)
            owner_id, orphan_id = owner.id, orphan.id
            owner_event_id = events[0].id
        main.claim_static_site_build(db.path, job_id=owner_id, run_id='offline-old-run',
            input_fingerprint='a'*64, effective_date='2026-11-15', request_watermark=None)
        async with db.get_session() as session:
            await session.execute(sql_text('''INSERT INTO kaggle_run_ledger(
                run_id,kind,status,token_hash,progress_json,created_at,updated_at,last_heartbeat_at,terminal_at
                ) VALUES(:run_id,'static_site_builder',:status,'offline-only','{}',:created,:updated,:updated,:terminal)'''),
                {'run_id': 'offline-old-run', 'status': ledger_status,
                 'created': (now-timedelta(hours=6)).isoformat(),
                 'updated': (now-timedelta(seconds=heartbeat_age)).isoformat(),
                 'terminal': now.isoformat() if ledger_status == 'complete' else None})
            await session.commit()
        async def handler(event_id, _db, _bot):
            calls.append(event_id)
            return False  # Admission proof only; no remote/provider/publication effect.
        monkeypatch.setitem(main.JOB_HANDLERS, 'static_site_build', handler)
        await main._run_due_jobs_once(db, None, allowed_tasks={main.JobTask.static_site_build}, max_jobs=1)
        async with db.get_session() as session:
            owner = await session.get(main.JobOutbox, owner_id)
            orphan = await session.get(main.JobOutbox, orphan_id)
        observed = {'calls': calls, 'owner_status': owner.status.value,
                    'owner_error': owner.last_error, 'orphan_status': orphan.status.value,
                    'orphan_error': orphan.last_error}
        assert (calls == [owner_event_id]) == expected_admitted, observed
        if orphan_age > 600:
            assert orphan.status == main.JobStatus.error, observed
            assert orphan.last_error == 'stale', observed
        if owner_running:
            assert owner.status == main.JobStatus.running, observed
    finally:
        await db.engine.dispose()


@pytest.mark.asyncio
@pytest.mark.parametrize("stale_status", ["pending", "error", "followup"])
async def test_static_site_rearm_clears_terminal_failure(tmp_path, monkeypatch, stale_status):
    """A rearmed static request must be selectable by the ordinary worker."""
    monkeypatch.setenv("STATIC_SITE_BUILD_PROFILE", "production-candidate")
    db = Database(str(tmp_path / "rearm.sqlite"))
    await db.init()
    now = datetime.now(timezone.utc)
    async def request(reason):
        return await main.enqueue_job(
            db, 0, JobTask.static_site_build,
            payload=make_request_payload(reason=reason, event_ids=[], trigger="operator_request"),
            coalesce_key="static_site_build:prod", next_run_at=now,
        )
    try:
        assert await request("initial") == "new"
        with sqlite3.connect(db.path) as conn:
            first = conn.execute("SELECT id FROM joboutbox WHERE task='static_site_build'").fetchone()[0]
            if stale_status == "followup":
                conn.execute("UPDATE joboutbox SET status='running' WHERE id=?", (first,))
            else:
                conn.execute("UPDATE joboutbox SET status=?, terminal_reason='failed' WHERE id=?", (stale_status, first))
        if stale_status == "followup":
            assert await request("followup") == "merged"
            with sqlite3.connect(db.path) as conn:
                first = conn.execute("SELECT id FROM joboutbox WHERE task='static_site_build' AND status='pending'").fetchone()[0]
                conn.execute("UPDATE joboutbox SET terminal_reason='failed' WHERE id=?", (first,))
        await request("fresh ordinary request")
        with sqlite3.connect(db.path) as conn:
            row = conn.execute("SELECT status, terminal_reason FROM joboutbox WHERE id=?", (first,)).fetchone()
            assert row == ("pending", None)
        if stale_status != "followup":
            calls = []
            async def handle(*args):
                calls.append(args[0])
                return False
            monkeypatch.setitem(main.JOB_HANDLERS, JobTask.static_site_build.value, handle)
            assert await main._run_due_jobs_once(db, None, allowed_tasks={JobTask.static_site_build}, max_jobs=1) == 1
            assert calls == [0]
    finally:
        await db.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("scenario", ["original", "continuous", "rearmed"])
async def test_failed_full_handoff_yields_to_deferred_vector(tmp_path, monkeypatch, scenario):
    import json
    from pathlib import Path
    from types import SimpleNamespace

    import event_vector_sync as evs
    from static_site_release import create_immutable_projection_snapshot, event_public_revision

    # Keep every data/scratch path in the disposable test directory.
    receipt = tmp_path / "vector.json"
    revision = tmp_path / "repo-sha"
    revision.write_text("a" * 40)
    for key, value in {
        "ENABLE_STATIC_SITE_KAGGLE_BUILDER": "1",
        "ENABLE_EVENT_VECTOR_SYNC": "1",
        "STATIC_SITE_BUILD_PROFILE": "production-candidate",
        "STATIC_SITE_RELATED_MODE": "pgvector",
        "STATIC_SITE_SECRET_CANDIDATE_REQUIRE_AUTHORIZED_SEARCH": "0",
        "STATIC_SITE_MAX_DEBOUNCE_SECONDS": "1800",
        "STATIC_SITE_REQUIRE_VECTOR_BARRIER": "1",
        "STATIC_SITE_IMAGE_REPO_SHA_FILE": str(revision),
        "STATIC_SITE_VECTOR_RECEIPT_PATH": str(receipt),
        "EVENT_VECTOR_SYNC_RECEIPT_PATH": str(receipt),
        "STATIC_SITE_ARTIFACT_ROOT": str(tmp_path / "artifacts"),
        "STATIC_SITE_RUNTIME_SCRATCH_ROOT": str(tmp_path),
        "STATIC_SITE_PROJECTION_SCRATCH_DIR": str(tmp_path / "build-snapshots"),
        "STATIC_SITE_OUTPUT_SCRATCH_DIR": str(tmp_path / "outputs"),
        "STATIC_SITE_STORAGE_WARN_FREE_MB": "0",
        "STATIC_SITE_STORAGE_CRITICAL_FREE_MB": "0",
        "STATIC_SITE_UNUSUAL_ENABLED": "0",
        "STATIC_SITE_UNUSUAL_MIGRATION": "0",
    }.items():
        monkeypatch.setenv(key, value)
    for key in ("FLY_APP_NAME", "FLY_MACHINE_ID", "STATIC_SITE_IMAGE_SOURCE_MANIFEST_FILE"):
        monkeypatch.delenv(key, raising=False)
    # This scheduler fixture uses a synthetic revision, not the image's baked tree.
    # Source identity binding is exercised independently above.
    monkeypatch.setattr(main, "_resolve_static_site_image_source_identity", lambda _sha: None)

    t = datetime.now(timezone.utc)
    clock = [t]

    class Clock(datetime):
        @classmethod
        def now(cls, tz=None):
            return clock[0].astimezone(tz) if tz else clock[0].replace(tzinfo=None)

    monkeypatch.setattr(main, "datetime", Clock)
    monkeypatch.setattr(evs, "datetime", Clock)
    date = (t.astimezone(evs.LOCAL_TZ).date() + timedelta(days=2)).isoformat()

    db = Database(str(tmp_path / "db.sqlite"))
    await db.init()
    try:
        async def add_event(title):
            async with db.get_session() as session:
                event = Event(title=title, description=title, date=date, time="18:00",
                              location_name="Зал", city="Калининград", source_text=title)
                session.add(event)
                await session.commit()
                await session.refresh(event)
                return int(event.id), event_public_revision(event)

        old_id, old_revision = await add_event("Старое событие")
        old_payload = make_request_payload(reason="previous projection", event_ids=[old_id],
                                           event_revisions={old_id: old_revision}, require_vector_barrier=True)
        old_path, old_manifest, _ = create_immutable_projection_snapshot(
            db.path, tmp_path / "event_vector_projections", request_payload=old_payload)
        snapshot, manifest, meta = create_immutable_projection_snapshot(
            old_path, tmp_path / "build-snapshots", request_payload=old_payload)
        hashes = dict(catalog_revision="c"*64, corpus_revision="a"*64,
                      search_document_revision="a"*64, search_v3_hash="a"*64, related_v1_hash="b"*64)
        receipt.write_text(json.dumps(dict(schema_version="event_vector_sync_receipt_v2",
            status="complete", complete=True, coverage={"status":"complete"},
            event_revisions={str(old_id): old_revision},
            projection_snapshot={"sqlite_path": str(old_path), "manifest_path": str(old_manifest)}, **hashes)))
        new_id, new_revision = await add_event("Новое событие после заморозки")
        payload = make_request_payload(reason="new Smart Update", event_ids=[old_id, new_id],
            event_revisions={old_id: old_revision, new_id: new_revision}, require_vector_barrier=True,
            effect_at=t if scenario == "original" else t-timedelta(minutes=31))
        run_id = "static-site:production-test:failed"
        fingerprint = "d" * 64
        build_id = "production-test"
        payload["remote_handoff"] = dict(build_id=build_id, run_id=run_id, repo_sha="a"*40,
            candidate_token="test-fixture", snapshot_path=str(snapshot), manifest_path=str(manifest),
            snapshot_id=meta.snapshot_id, snapshot_sha256=meta.sha256, input_fingerprint=fingerprint,
            current_datetime=t.astimezone(evs.LOCAL_TZ).isoformat(), profile="production-candidate")
        async with db.get_session() as session:
            static = JobOutbox(event_id=old_id, task=JobTask.static_site_build,
                payload=payload, status=JobStatus.pending, coalesce_key="static_site_build:prod",
                updated_at=t, next_run_at=t+timedelta(seconds=10))
            vector = JobOutbox(event_id=new_id, task=JobTask.event_vector_sync,
                status=JobStatus.pending, coalesce_key="event_vector_sync:prod",
                updated_at=t, next_run_at=t)
            session.add_all([static, vector])
            await session.commit()
            await session.refresh(static)
            await session.refresh(vector)
            static_id, vector_id = int(static.id), int(vector.id)
        claim = main.claim_static_site_build(db.path, job_id=static_id, run_id=run_id,
            input_fingerprint=fingerprint, effective_date=t.astimezone(evs.LOCAL_TZ).date().isoformat(),
            request_watermark=payload["target_watermark"], now=t)
        assert claim.action == "claimed"
        with sqlite3.connect(db.path) as con:
            con.execute("""INSERT INTO kaggle_run_ledger(run_id, kind, status, token_hash,
                        progress_json, dataset_ref, created_at, updated_at, terminal_at)
                        VALUES (?, 'static_site_builder', 'failed', 'test', '{}', 'offline/input', ?, ?, ?)""",
                        (run_id, t.isoformat(), t.isoformat(), t.isoformat()))

        # Execute real outbox, claim recovery, guard, export and receipt/snapshot logic.
        # Only the two external transports are simulated; no provider is contacted.
        real_exec = asyncio.create_subprocess_exec
        calls = []
        exported = set()
        submitted_ids = []
        expected_ids = {old_id, new_id}
        successor_ids = []

        async def ingest(title):
            event_id, revision = await add_event(title)
            # Same two ordinary producers as schedule_event_update_tasks.
            await main.enqueue_static_site_build_request(
                db, reason="smart_update", event_ids=[event_id], event_revisions={event_id: revision},
                trigger="smart_update", delay_seconds=900)
            await main.enqueue_job(
                db, event_id, JobTask.event_vector_sync,
                payload={"reason": "smart_update", "event_id": event_id},
                coalesce_key="event_vector_sync:prod", next_run_at=clock[0]+timedelta(seconds=90))
            return event_id

        async def empty_readline():
            return b""

        async def transport(*cmd, **kwargs):
            script = Path(cmd[1]).name
            if script == "run_static_site_builder_kaggle.py":
                adopt = "--adopt-existing" in cmd
                calls.append("adopt-unavailable" if adopt else "replacement-submit")
                if not adopt:
                    # The external runner commits its durable handoff before returning.
                    submitted = cmd[cmd.index("--run-id") + 1]
                    with sqlite3.connect(cmd[cmd.index("--db") + 1]) as con:
                        submitted_ids.append({row[0] for row in con.execute("SELECT id FROM event")})
                    stamp = clock[0].isoformat()
                    with sqlite3.connect(db.path) as con:
                        con.execute("""INSERT INTO kaggle_run_ledger(run_id, kind, status, token_hash,
                            progress_json, dataset_ref, created_at, updated_at)
                            VALUES (?, 'static_site_builder', 'alive', 'test', '{}', 'offline/input', ?, ?)""",
                            (submitted, stamp, stamp))
                async def communicate():
                    return b"", None
                async def wait():
                    return 76 if adopt else 0
                return SimpleNamespace(returncode=76 if adopt else 0, communicate=communicate,
                                       wait=wait, stdout=SimpleNamespace(readline=empty_readline))
            if script == "sync_event_search_vectors_to_supabase.py":
                calls.append("vector-project")
                data = json.loads(Path(cmd[cmd.index("--preview-events-json")+1]).read_text())
                exported.update(int(e["id"]) for e in data["events"])
                if scenario != "original":
                    # The immutable export is already frozen; normal intake creates
                    # the next vector job while this one is still running.
                    successor_ids.append(await ingest("Следующее событие во время vector"))
                n = len(exported)
                Path(cmd[cmd.index("--report-json")+1]).write_text(json.dumps(dict(
                    events=n, documents_upserted=n, complete=True, embedding_model="gemini-embedding-2",
                    embedding_dim=768, coverage={"status":"complete","eligible_event_count":n},
                    **hashes)))
                async def wait():
                    return 0
                return SimpleNamespace(wait=wait, stdout=SimpleNamespace(readline=empty_readline))
            assert script == "export-production-preview-data.py", script
            return await real_exec(*cmd, **kwargs)

        monkeypatch.setattr(asyncio, "create_subprocess_exec", transport)
        tasks = {JobTask.static_site_build, JobTask.event_vector_sync}
        await main._run_due_jobs_once(db, None, allowed_tasks=tasks)
        async with db.get_session() as session:
            v = await session.get(JobOutbox, vector_id)
            assert v.status == JobStatus.pending
            assert v.last_error == "event_vector_sync_release_guard:static_build_active"
            due = main._ensure_utc(v.next_run_at)
            assert due > t+timedelta(seconds=10)
        clock[0] = t+timedelta(seconds=11)
        await main._run_due_jobs_once(db, None, allowed_tasks=tasks)
        assert calls and calls[0] == "adopt-unavailable", calls
        if scenario == "rearmed":
            # Between terminal recovery and vector advancement, ordinary intake
            # merges both lanes. The static max debounce is already exhausted.
            clock[0] += timedelta(seconds=1)
            expected_ids.add(await ingest("Новое событие после recovery"))
            async with db.get_session() as session:
                v = await session.get(JobOutbox, vector_id)
                due = main._ensure_utc(v.next_run_at)
                assert due > clock[0]
                pending_build = await session.get(JobOutbox, static_id)
                assert main._ensure_utc(pending_build.next_run_at) <= clock[0]
            await main._run_due_jobs_once(db, None, allowed_tasks=tasks)
            assert calls == ["adopt-unavailable"], "re-armed guarded vector was overtaken"
        clock[0] = due+timedelta(milliseconds=1)
        await main._run_due_jobs_once(db, None, allowed_tasks=tasks)
        # With the old immediate replacement this event remains absent forever.
        assert exported == expected_ids, f"new event absent from vector export, calls={calls}"
        assert calls == ["adopt-unavailable", "vector-project"]
        current = json.loads(receipt.read_text())
        assert current["complete"] is True and str(new_id) in current["event_revisions"]
        with sqlite3.connect(current["projection_snapshot"]["sqlite_path"]) as con:
            assert con.execute("SELECT id FROM event WHERE id=?", (new_id,)).fetchone() == (new_id,)
        async with db.get_session() as session:
            assert (await session.get(JobOutbox, vector_id)).status == JobStatus.done
            pending_build = await session.get(JobOutbox, static_id)
            assert pending_build.status == JobStatus.pending
            build_due = main._ensure_utc(pending_build.next_run_at)
            successor = (await session.execute(select(JobOutbox).where(
                JobOutbox.task == JobTask.event_vector_sync,
                JobOutbox.status == JobStatus.pending,
            ))).scalar_one_or_none()
            if scenario != "original":
                assert successor is not None and successor.event_id == successor_ids[0]
                assert successor.last_error is None
                assert main._ensure_utc(successor.next_run_at) > max(clock[0], build_due)
                successor_job_id = successor.id
            else:
                assert successor is None
        assert evs.static_release_guard(db.path) is None
        clock[0] = max(clock[0], build_due) + timedelta(milliseconds=1)
        await main._run_due_jobs_once(db, None, allowed_tasks=tasks)
        assert calls == ["adopt-unavailable", "vector-project", "replacement-submit"]
        assert submitted_ids == [expected_ids]
        if scenario != "original":
            async with db.get_session() as session:
                assert (await session.get(JobOutbox, successor_job_id)).status == JobStatus.pending
        assert evs.static_release_guard(db.path)["reason"] == "static_build_active"
    finally:
        await db.close()

@pytest.mark.asyncio
@pytest.mark.parametrize("remote_status", ["failed", "done"])
async def test_rejected_terminal_failed_recovery_releases_claim(monkeypatch, remote_status):
    from types import SimpleNamespace
    from unittest.mock import AsyncMock
    sha, fingerprint = "a" * 40, "b" * 64
    run_id = "static-site:production-failed:run"
    claim = SimpleNamespace(run_id=run_id, input_fingerprint=fingerprint,
        dataset_ref="owner/input", effective_date="2026-11-29", claim_token="exact-claim",
        remote_status=remote_status, remote_terminal_at="2026-11-29T17:43:12Z")
    handoff = dict(build_id="production-failed", run_id=run_id, repo_sha=sha,
        candidate_token="c" * 43, snapshot_path="/data/original.sqlite",
        manifest_path="/data/original.manifest.json", input_fingerprint=fingerprint,
        current_datetime="2026-11-29T19:23:00+02:00", profile="production-candidate")
    monkeypatch.setattr(main, "recoverable_static_site_build", lambda *a, **kw: claim)
    monkeypatch.setattr(main, "validate_snapshot", lambda *a: SimpleNamespace(
        snapshot_id="original", sha256="d" * 64, size_bytes=1))
    async def launch(*args, **kwargs):
        async def communicate(): return b"", None
        return SimpleNamespace(returncode=0, communicate=communicate)
    monkeypatch.setattr(main.asyncio, "create_subprocess_exec", launch)
    rejected = AsyncMock(side_effect=main.StaticSitePermanentError("static_site_result_not_successful"))
    monkeypatch.setattr(main, "_finish_static_site_candidate", rejected)
    finishes = []
    monkeypatch.setattr(main, "finish_static_site_build_claim", lambda *a, **kw: finishes.append(kw))
    with pytest.raises(main.StaticSitePermanentError, match="result_not_successful"):
        await main._recover_previous_static_site_attempt(
            db=SimpleNamespace(path="/data/db.sqlite"), job_id=12,
            request_payload={"remote_handoff": handoff}, limit=5000,
            current_repo_sha=sha, current_source_identity=None)
    assert len(finishes) == (1 if remote_status == "failed" else 0)
    if finishes:
        assert finishes[0]["claim_token"] == "exact-claim"
        assert finishes[0]["run_id"] == run_id
        assert finishes[0]["success"] is False
