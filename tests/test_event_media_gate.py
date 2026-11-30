from __future__ import annotations

import hashlib
import importlib.util
import io
import json
import sqlite3
import urllib.request
from pathlib import Path
from types import SimpleNamespace

import pytest
from PIL import Image, PngImagePlugin
from sqlmodel import select

from db import Database
import event_media
from event_media import (
    APPROVED,
    DUPLICATE,
    PENDING_REVIEW,
    DownloadedPoster,
    _insert_pair_review_if_absent,
    get_event_gallery_urls,
    review_next_event_media_pair,
)
from media_dedup import compute_image_fingerprints
from media_dedup import prepare_image_for_supabase
from models import (
    Event,
    EventImageGeometry,
    EventMediaPairReview,
    EventPoster,
    JobOutbox,
    JobStatus,
    JobTask,
)
from smart_event_update import (
    PosterCandidate,
    _apply_posters,
    _poster_source_exact_variant_hash,
)


def _png_bytes(*, metadata: str) -> bytes:
    image = Image.new("RGB", (64, 48), (20, 100, 180))
    info = PngImagePlugin.PngInfo()
    info.add_text("note", metadata)
    out = io.BytesIO()
    image.save(out, format="PNG", pnginfo=info)
    return out.getvalue()


def _pattern_png_bytes(*, invert: bool = False) -> bytes:
    image = Image.new("RGB", (64, 48), "white" if invert else "black")
    for x in range(32):
        for y in range(48):
            image.putpixel((x, y), (0, 0, 0) if invert else (255, 255, 255))
    out = io.BytesIO()
    image.save(out, format="PNG")
    return out.getvalue()


def _event() -> Event:
    return Event(
        title="Тестовое событие",
        description="Описание",
        date="2026-08-01",
        time="18:00",
        location_name="Площадка",
        source_text="Источник",
        photo_urls=[],
        photo_count=0,
    )


@pytest.mark.asyncio
async def test_rejected_semantic_object_cannot_reenter_gallery_with_new_row(tmp_path) -> None:
    db = Database(str(tmp_path / "rejected-reingest.sqlite"))
    await db.init()
    url = "https://static.kenigevents.ru/p/image/v2/ee/same.webp"
    path = "p/image/v2/ee/same.webp"
    async with db.get_session() as session:
        event = _event()
        session.add(event)
        await session.flush()
        session.add(EventPoster(
            event_id=event.id,
            poster_hash="source-old",
            supabase_url=url,
            supabase_path=path,
            review_status="rejected",
            review_reason="media_role_visible_date_conflict",
        ))
        session.add(EventPoster(
            event_id=event.id,
            poster_hash="source-new",
            supabase_url=url,
            supabase_path=path,
            review_status="approved",
        ))
        await session.flush()
        assert await get_event_gallery_urls(session, event.id, legacy_fallback=False) == []
    await db.close()


@pytest.mark.asyncio
async def test_smart_update_does_not_reopen_rejected_exact_object(tmp_path, monkeypatch) -> None:
    monkeypatch.setenv("EVENT_MEDIA_REQUIRE_CDN", "0")
    db = Database(str(tmp_path / "rejected-reimport.sqlite"))
    await db.init()
    digest = "e" * 64
    path = f"p/image/v2/ee/{digest}.webp"
    url = f"https://static.kenigevents.ru/{path}"
    async with db.get_session() as session:
        event = _event()
        session.add(event)
        await session.flush()
        session.add(EventPoster(
            event_id=event.id,
            poster_hash="old-source",
            supabase_url=url,
            supabase_path=path,
            raw_sha256=digest,
            review_status="rejected",
            review_reason="media_role_visible_date_conflict",
        ))
        await session.flush()
        added, *_ = await _apply_posters(session, event.id, [PosterCandidate(
            sha256="new-source",
            supabase_url=url,
            supabase_path=path,
        )])
        rows = (await session.execute(select(EventPoster).where(EventPoster.event_id == event.id))).scalars().all()
        assert added == 0
        assert len(rows) == 1
        assert rows[0].review_status == "rejected"
    await db.close()


@pytest.mark.asyncio
async def test_pair_review_insert_is_idempotent_on_unique_input_hash(tmp_path) -> None:
    db = Database(str(tmp_path / "db.sqlite"))
    await db.init()
    async with db.get_session() as session:
        event = _event()
        session.add(event)
        await session.commit()
        await session.refresh(event)
        left = EventPoster(
            event_id=event.id,
            poster_hash="left",
            supabase_url="https://static.example/left.webp",
            review_status=APPROVED,
        )
        right = EventPoster(
            event_id=event.id,
            poster_hash="right",
            supabase_url="https://static.example/right.webp",
            review_status=PENDING_REVIEW,
        )
        session.add(left)
        session.add(right)
        await session.commit()
        await session.refresh(left)
        await session.refresh(right)

        first = await _insert_pair_review_if_absent(
            session,
            event_id=event.id,
            left_poster_id=left.id,
            right_poster_id=right.id,
            context_hash="context",
            pair_input_hash="same-input",
        )
        second = await _insert_pair_review_if_absent(
            session,
            event_id=event.id,
            left_poster_id=left.id,
            right_poster_id=right.id,
            context_hash="context",
            pair_input_hash="same-input",
        )
        await session.commit()
        rows = list(
            (
                await session.execute(
                    select(EventMediaPairReview).where(
                        EventMediaPairReview.pair_input_hash == "same-input"
                    )
                )
            ).scalars().all()
        )

    assert first is True
    assert second is False
    assert len(rows) == 1


def test_fingerprints_distinguish_raw_container_but_match_pixels() -> None:
    left = _png_bytes(metadata="left")
    right = _png_bytes(metadata="right")
    left_fp = compute_image_fingerprints(left)
    right_fp = compute_image_fingerprints(right)

    assert left_fp is not None and right_fp is not None
    assert left_fp.raw_sha256 != right_fp.raw_sha256
    assert left_fp.pixel_sha256 == right_fp.pixel_sha256
    assert left_fp.dhash_hex == right_fp.dhash_hex
    assert len(left_fp.phash_hex) == 64


@pytest.mark.asyncio
async def test_current_yandex_bucket_url_is_canonicalized_to_cdn(monkeypatch) -> None:
    monkeypatch.setenv("EVENT_MEDIA_REQUIRE_CDN", "1")
    monkeypatch.setenv("PUBLIC_ASSET_BASE_URL", "https://static.kenigevents.ru")
    candidate = PosterCandidate(
        supabase_url=(
            "https://storage.yandexcloud.net/kenigevents.ru/"
            f"p/image/v2/aa/{'a' * 64}.webp"
        )
    )

    assert await event_media.materialize_event_media_candidate_to_cdn(candidate)
    assert candidate.supabase_url == (
        f"https://static.kenigevents.ru/p/image/v2/aa/{'a' * 64}.webp"
    )
    assert candidate.supabase_path == f"p/image/v2/aa/{'a' * 64}.webp"
    assert candidate.raw_sha256 == "a" * 64


@pytest.mark.asyncio
async def test_legacy_managed_poster_is_rematerialized_to_exact_v2(monkeypatch) -> None:
    monkeypatch.setenv("PUBLIC_ASSET_BASE_URL", "https://static.kenigevents.ru")
    source_bytes = _pattern_png_bytes()

    def download(url: str, *, max_bytes: int, timeout: float):
        del max_bytes, timeout
        return DownloadedPoster(source_bytes, "image/webp", url)

    monkeypatch.setattr(event_media, "_download_url", download)
    monkeypatch.setattr(
        "yandex_storage.upload_yandex_public_bytes",
        lambda _data, *, object_path, content_type, **_kwargs: (
            f"https://static.kenigevents.ru/{object_path}"
        ),
    )
    candidate = PosterCandidate(
        supabase_url=(
            "https://static.kenigevents.ru/"
            f"p/dh16/aa/{'a' * 64}.webp"
        ),
        supabase_path=f"p/dh16/aa/{'a' * 64}.webp",
    )

    assert await event_media.materialize_event_media_candidate_to_cdn(candidate)
    assert candidate.supabase_path.startswith("p/image/v2/")
    assert candidate.supabase_url.endswith(candidate.supabase_path)
    assert candidate.raw_sha256 == candidate.supabase_path.split("/")[-1][:-5]


@pytest.mark.asyncio
async def test_cdn_display_url_change_invalidates_visual_evidence(monkeypatch) -> None:
    monkeypatch.setenv("EVENT_MEDIA_REQUIRE_CDN", "1")
    monkeypatch.setenv("PUBLIC_ASSET_BASE_URL", "https://static.kenigevents.ru")
    candidate = SimpleNamespace(
        supabase_url=(
            "https://storage.yandexcloud.net/kenigevents.ru/"
            f"p/image/v2/aa/{'a' * 64}.webp"
        ),
        catbox_url=None,
        image_geometry_id=42,
        pixel_sha256="1" * 64,
        media_semantic_status="classified",
        media_semantic_reason_code=None,
        media_role="event_photo",
        focal_x=0.4,
        focal_y=0.5,
        safe_crop=True,
    )

    assert await event_media.materialize_event_media_candidate_to_cdn(candidate)

    assert candidate.supabase_url == (
        f"https://static.kenigevents.ru/p/image/v2/aa/{'a' * 64}.webp"
    )
    assert candidate.image_geometry_id is None
    assert candidate.pixel_sha256 is None
    assert candidate.media_semantic_status == "pending"
    assert candidate.media_semantic_reason_code == "display_identity_changed"
    assert candidate.media_role is None
    assert candidate.focal_x is None and candidate.focal_y is None
    assert candidate.safe_crop is False


@pytest.mark.asyncio
async def test_geometry_download_never_falls_back_from_display_to_source(
    monkeypatch,
) -> None:
    monkeypatch.setenv("EVENT_MEDIA_REQUIRE_CDN", "1")
    monkeypatch.setenv("PUBLIC_ASSET_BASE_URL", "https://static.kenigevents.ru")
    calls: list[str] = []

    def download(url: str, *, max_bytes: int, timeout: float):
        del max_bytes, timeout
        calls.append(url)
        if url == "https://static.kenigevents.ru/current.webp":
            raise OSError("managed object unavailable")
        return DownloadedPoster(b"different source", "image/jpeg", url)

    monkeypatch.setattr(event_media, "_download_url", download)
    poster = EventPoster(
        event_id=1,
        poster_hash="display-only-download",
        supabase_url="https://static.kenigevents.ru/current.webp",
        catbox_url="https://source.example/different.jpg",
        review_status=APPROVED,
    )

    with pytest.raises(RuntimeError, match="managed object unavailable"):
        await event_media._download_poster(poster)

    assert calls == ["https://static.kenigevents.ru/current.webp"]


@pytest.mark.asyncio
async def test_cdn_retry_preserves_unique_raw_sha_survivor(
    tmp_path, monkeypatch
) -> None:
    monkeypatch.setenv("EVENT_MEDIA_REQUIRE_CDN", "1")
    monkeypatch.setenv("PUBLIC_ASSET_BASE_URL", "https://static.kenigevents.ru")
    source_bytes = _pattern_png_bytes()
    prepared = prepare_image_for_supabase(source_bytes)
    assert prepared is not None
    digest = prepared.encoded_sha256

    def download(_url: str, *, max_bytes: int, timeout: float) -> DownloadedPoster:
        del max_bytes, timeout
        return DownloadedPoster(
            data=source_bytes,
            mime_type="image/png",
            source_url="https://source.example/duplicate.png",
        )

    monkeypatch.setattr(event_media, "_download_url", download)
    monkeypatch.setattr(
        "yandex_storage.upload_yandex_public_bytes",
        lambda _data, *, object_path, content_type, **_kwargs: (
            f"https://static.kenigevents.ru/{object_path}"
        ),
    )

    db = Database(str(tmp_path / "db.sqlite"))
    await db.init()
    async with db.get_session() as session:
        event = _event()
        session.add(event)
        await session.commit()
        await session.refresh(event)
        survivor = EventPoster(
            event_id=int(event.id),
            poster_hash="survivor",
            supabase_url="https://static.kenigevents.ru/p/dh16/aa/survivor.webp",
            raw_sha256=digest,
            review_status=APPROVED,
            display_order=0,
        )
        retry = EventPoster(
            event_id=int(event.id),
            poster_hash="retry",
            catbox_url="https://source.example/duplicate.png",
            review_status=PENDING_REVIEW,
            display_order=1,
        )
        session.add(survivor)
        session.add(retry)
        await session.commit()
        await session.refresh(retry)

        updated, failed = await event_media.materialize_event_posters_to_cdn(
            session, int(event.id)
        )
        await session.commit()
        await session.refresh(retry)

    await db.engine.dispose()
    assert updated == 2
    assert failed == 0
    assert retry.supabase_url.startswith("https://static.kenigevents.ru/p/image/v2/")
    assert retry.raw_sha256 is None


@pytest.mark.asyncio
async def test_exact_v2_early_return_preserves_unique_raw_sha_survivor(
    tmp_path, monkeypatch
) -> None:
    monkeypatch.setenv("EVENT_MEDIA_REQUIRE_CDN", "1")
    monkeypatch.setenv("PUBLIC_ASSET_BASE_URL", "https://static.kenigevents.ru")
    digest = "a" * 64
    exact_path = f"p/image/v2/aa/{digest}.webp"
    exact_url = f"https://static.kenigevents.ru/{exact_path}"

    db = Database(str(tmp_path / "exact-early-return.sqlite"))
    await db.init()
    async with db.get_session() as session:
        event = _event()
        session.add(event)
        await session.flush()
        survivor = EventPoster(
            event_id=int(event.id),
            poster_hash="survivor",
            supabase_url=exact_url,
            supabase_path=exact_path,
            raw_sha256=digest,
            thumbnail_256_url="https://static.kenigevents.ru/t/256/a.webp",
            thumbnail_512_url="https://static.kenigevents.ru/t/512/a.webp",
            review_status=APPROVED,
            display_order=0,
        )
        duplicate = EventPoster(
            event_id=int(event.id),
            poster_hash="duplicate",
            supabase_url=exact_url,
            supabase_path=exact_path,
            thumbnail_256_url="https://static.kenigevents.ru/t/256/b.webp",
            thumbnail_512_url="https://static.kenigevents.ru/t/512/b.webp",
            review_status=APPROVED,
            display_order=1,
        )
        session.add(survivor)
        session.add(duplicate)
        await session.commit()

        updated, failed = await event_media.materialize_event_posters_to_cdn(
            session, int(event.id)
        )
        await session.commit()
        await session.refresh(duplicate)

    await db.engine.dispose()
    assert updated == 0
    assert failed == 0
    assert duplicate.raw_sha256 is None


@pytest.mark.asyncio
async def test_smart_update_merge_does_not_claim_another_rows_raw_sha(
    tmp_path, monkeypatch
) -> None:
    monkeypatch.setenv("EVENT_MEDIA_REQUIRE_CDN", "0")
    digest = "b" * 64
    exact_path = f"p/image/v2/bb/{digest}.webp"
    exact_url = f"https://static.kenigevents.ru/{exact_path}"
    db = Database(str(tmp_path / "smart-merge-raw-conflict.sqlite"))
    await db.init()
    async with db.get_session() as session:
        event = _event()
        session.add(event)
        await session.flush()
        matched_by_source = EventPoster(
            event_id=int(event.id),
            poster_hash="source-candidate",
            review_status=APPROVED,
            display_order=0,
        )
        raw_owner = EventPoster(
            event_id=int(event.id),
            poster_hash="other-source",
            supabase_url=exact_url,
            supabase_path=exact_path,
            raw_sha256=digest,
            review_status=APPROVED,
            display_order=1,
        )
        session.add(matched_by_source)
        session.add(raw_owner)
        await session.commit()

        await _apply_posters(
            session,
            int(event.id),
            [
                PosterCandidate(
                    sha256="source-candidate",
                    raw_sha256=digest,
                    supabase_url=exact_url,
                    supabase_path=exact_path,
                )
            ],
        )
        await session.commit()
        await session.refresh(matched_by_source)
        await session.refresh(raw_owner)

    await db.engine.dispose()
    assert matched_by_source.raw_sha256 is None
    assert matched_by_source.supabase_url is None
    assert matched_by_source.supabase_path is None
    assert raw_owner.raw_sha256 == digest
    assert raw_owner.supabase_url == exact_url
    assert raw_owner.supabase_path == exact_path


@pytest.mark.asyncio
async def test_repeated_source_reconcile_does_not_replace_classified_exact_v2_row(
    tmp_path, monkeypatch
) -> None:
    """A mutable provenance URL must not reset exact visual evidence forever."""

    monkeypatch.setenv("EVENT_MEDIA_REQUIRE_CDN", "0")
    source_url = "https://source.example/mutable-poster.jpg"
    old_raw = "a" * 64
    new_raw = "b" * 64
    old_path = f"p/image/v2/aa/{old_raw}.webp"
    new_path = f"p/image/v2/bb/{new_raw}.webp"
    old_url = f"https://static.kenigevents.ru/{old_path}"
    new_url = f"https://static.kenigevents.ru/{new_path}"
    db = Database(str(tmp_path / "exact-source-convergence.sqlite"))
    await db.init()
    async with db.get_session() as session:
        event = _event()
        session.add(event)
        await session.flush()
        geometry = EventImageGeometry(
            pixel_sha256="1" * 64,
            model=event_media.image_geometry_model(),
            prompt_version=event_media.IMAGE_GEOMETRY_PROMPT_VERSION,
            status="classified",
        )
        session.add(geometry)
        await session.flush()
        canonical = EventPoster(
            event_id=int(event.id),
            poster_hash="old-source-identity",
            catbox_url=source_url,
            supabase_url=old_url,
            supabase_path=old_path,
            raw_sha256=old_raw,
            pixel_sha256="1" * 64,
            image_geometry_id=int(geometry.id),
            review_status=APPROVED,
            display_order=0,
            media_semantic_status="classified",
            media_semantic_prompt_version=event_media.MEDIA_ROLE_PROMPT_VERSION,
            media_semantic_context_hash=event_media._context_hash(event),
            media_role="event_photo",
            safe_crop=True,
        )
        session.add(canonical)
        await session.commit()

        def candidate() -> PosterCandidate:
            return PosterCandidate(
                sha256="new-source-identity",
                catbox_url=source_url,
                supabase_url=new_url,
                supabase_path=new_path,
                raw_sha256=new_raw,
            )

        first_added, *_ = await _apply_posters(
            session, int(event.id), [candidate()]
        )
        await session.commit()
        second_added, *_ = await _apply_posters(
            session, int(event.id), [candidate()]
        )
        await session.commit()
        await session.refresh(canonical)
        rows = list(
            (
                await session.execute(
                    select(EventPoster)
                    .where(EventPoster.event_id == int(event.id))
                    .order_by(EventPoster.id.asc())
                )
            ).scalars()
        )

    await db.engine.dispose()
    assert first_added == 1
    assert second_added == 0
    assert len(rows) == 2
    assert canonical.supabase_url == old_url
    assert canonical.supabase_path == old_path
    assert canonical.raw_sha256 == old_raw
    assert canonical.pixel_sha256 == "1" * 64
    assert canonical.image_geometry_id == geometry.id
    assert canonical.media_semantic_status == "classified"
    assert canonical.media_role == "event_photo"
    assert canonical.safe_crop is True
    assert rows[1].supabase_url == new_url
    assert rows[1].raw_sha256 == new_raw


@pytest.mark.asyncio
async def test_stable_source_hash_with_new_exact_rendition_uses_stable_variant(
    tmp_path, monkeypatch
) -> None:
    """A mutable source hash may not violate the per-event unique constraint."""

    monkeypatch.setenv("EVENT_MEDIA_REQUIRE_CDN", "0")
    source_hash = "source-hash-stays-stable"
    old_raw = "a" * 64
    new_raw = "b" * 64
    canonical_raw = "c" * 64

    def exact_path(digest: str) -> str:
        return f"p/image/v2/{digest[:2]}/{digest}.webp"

    def exact_url(digest: str) -> str:
        return f"https://static.kenigevents.ru/{exact_path(digest)}"

    db = Database(str(tmp_path / "stable-source-new-exact.sqlite"))
    await db.init()
    async with db.get_session() as session:
        event = _event()
        session.add(event)
        await session.flush()
        geometry = EventImageGeometry(
            pixel_sha256="1" * 64,
            model=event_media.image_geometry_model(),
            prompt_version=event_media.IMAGE_GEOMETRY_PROMPT_VERSION,
            status="classified",
        )
        session.add(geometry)
        await session.flush()
        canonical = EventPoster(
            event_id=int(event.id),
            poster_hash="canonical",
            supabase_url=exact_url(canonical_raw),
            supabase_path=exact_path(canonical_raw),
            raw_sha256=canonical_raw,
            pixel_sha256="1" * 64,
            image_geometry_id=int(geometry.id),
            review_status=APPROVED,
            display_order=0,
        )
        old_source_alias = EventPoster(
            event_id=int(event.id),
            poster_hash=source_hash,
            catbox_url="https://source.example/mutable.jpg",
            supabase_url=exact_url(old_raw),
            supabase_path=exact_path(old_raw),
            raw_sha256=old_raw,
            pixel_sha256="1" * 64,
            image_geometry_id=int(geometry.id),
            review_status=DUPLICATE,
            duplicate_of_id=None,
            display_order=1,
            media_semantic_status="classified",
            media_role="event_photo",
            safe_crop=True,
        )
        session.add(canonical)
        session.add(old_source_alias)
        await session.commit()

        def candidate() -> PosterCandidate:
            return PosterCandidate(
                sha256=source_hash,
                catbox_url="https://source.example/mutable.jpg",
                supabase_url=exact_url(new_raw),
                supabase_path=exact_path(new_raw),
                raw_sha256=new_raw,
            )

        first_added, *_ = await _apply_posters(
            session, int(event.id), [candidate()]
        )
        await session.commit()
        second_added, *_ = await _apply_posters(
            session, int(event.id), [candidate()]
        )
        await session.commit()
        await session.refresh(old_source_alias)
        rows = list(
            (
                await session.execute(
                    select(EventPoster)
                    .where(EventPoster.event_id == int(event.id))
                    .order_by(EventPoster.id.asc())
                )
            ).scalars()
        )

    await db.engine.dispose()
    assert first_added == 1
    assert second_added == 0
    assert len(rows) == 3
    assert old_source_alias.poster_hash == source_hash
    assert old_source_alias.supabase_path == exact_path(old_raw)
    assert old_source_alias.raw_sha256 == old_raw
    assert old_source_alias.image_geometry_id == geometry.id
    assert old_source_alias.media_semantic_status == "classified"
    assert old_source_alias.safe_crop is True
    variant = rows[2]
    assert variant.poster_hash == _poster_source_exact_variant_hash(
        source_hash, new_raw
    )
    assert variant.poster_hash != source_hash
    assert variant.supabase_path == exact_path(new_raw)
    assert variant.raw_sha256 == new_raw


@pytest.mark.asyncio
async def test_cdn_object_path_uses_exact_encoded_hash_not_shared_dhash(monkeypatch) -> None:
    monkeypatch.setenv("PUBLIC_ASSET_BASE_URL", "https://static.kenigevents.ru")
    source_payloads = {
        "https://source.example/one.png": b"source-one",
        "https://source.example/two.png": b"source-two",
    }
    prepared_payloads = {
        b"source-one": b"encoded-one",
        b"source-two": b"encoded-two",
    }

    def download(url: str, *, max_bytes: int, timeout: float) -> DownloadedPoster:
        del max_bytes, timeout
        return DownloadedPoster(source_payloads[url], "image/png", url)

    def prepare(payload: bytes, **_kwargs):
        encoded = prepared_payloads[payload]
        return SimpleNamespace(
            dhash_hex="ab" * 32,
            webp_bytes=encoded,
            encoded_sha256=hashlib.sha256(encoded).hexdigest(),
            width=64,
            height=48,
            thumbnails=(),
        )

    uploaded_paths: list[str] = []

    def upload(_data, *, object_path, content_type, **_kwargs):
        del content_type
        uploaded_paths.append(object_path)
        return f"https://static.kenigevents.ru/{object_path}"

    monkeypatch.setattr(event_media, "_download_url", download)
    monkeypatch.setattr("media_dedup.prepare_image_for_supabase", prepare)
    monkeypatch.setattr("yandex_storage.upload_yandex_public_bytes", upload)
    first = PosterCandidate(
        catbox_url="https://source.example/one.png", sha256="f" * 64
    )
    second = PosterCandidate(catbox_url="https://source.example/two.png")

    assert await event_media.materialize_event_media_candidate_to_cdn(first)
    assert await event_media.materialize_event_media_candidate_to_cdn(second)

    assert first.phash == second.phash == "ab" * 32
    assert first.sha256 == "f" * 64
    assert first.raw_sha256 == hashlib.sha256(b"encoded-one").hexdigest()
    assert second.raw_sha256 == hashlib.sha256(b"encoded-two").hexdigest()
    assert first.supabase_path != second.supabase_path
    assert uploaded_paths == [first.supabase_path, second.supabase_path]
    assert all(path.startswith("p/image/v2/") for path in uploaded_paths)


@pytest.mark.asyncio
async def test_smart_update_display_identity_change_invalidates_visual_evidence(
    tmp_path, monkeypatch
) -> None:
    monkeypatch.setenv("EVENT_MEDIA_REQUIRE_CDN", "0")
    db = Database(str(tmp_path / "identity-change.sqlite"))
    await db.init()
    async with db.get_session() as session:
        event = _event()
        session.add(event)
        await session.flush()
        geometry = EventImageGeometry(
            pixel_sha256="1" * 64,
            model=event_media.image_geometry_model(),
            prompt_version=event_media.IMAGE_GEOMETRY_PROMPT_VERSION,
            status="classified",
        )
        session.add(geometry)
        await session.flush()
        poster = EventPoster(
            event_id=int(event.id),
            poster_hash="a" * 64,
            raw_sha256="a" * 64,
            pixel_sha256="1" * 64,
            perceptual_hash="2" * 64,
            phash="3" * 64,
            supabase_url="https://static.example/old.webp",
            supabase_path="p/image/v2/old.webp",
            review_status=APPROVED,
            width=1200,
            height=800,
            mime_type="image/webp",
            image_geometry_id=int(geometry.id),
            media_semantic_status="classified",
            media_semantic_prompt_version=event_media.MEDIA_ROLE_PROMPT_VERSION,
            media_semantic_context_hash=event_media._context_hash(event),
            media_role="event_photo",
            focal_x=0.4,
            focal_y=0.5,
            safe_crop=True,
            thumbnail_256_url="https://static.example/old-256.webp",
            thumbnail_512_url="https://static.example/old-512.webp",
        )
        session.add(poster)
        await session.commit()

        await _apply_posters(
            session,
            int(event.id),
            [
                PosterCandidate(
                    supabase_url="https://static.example/new.webp",
                    supabase_path="p/image/v2/new.webp",
                    sha256="a" * 64,
                )
            ],
        )
        await session.commit()
        await session.refresh(poster)
        job = (
            await session.execute(
                select(JobOutbox).where(
                    JobOutbox.event_id == int(event.id),
                    JobOutbox.task == JobTask.event_media_review,
                )
            )
        ).scalar_one_or_none()

    await db.engine.dispose()
    assert poster.supabase_url == "https://static.example/new.webp"
    assert poster.pixel_sha256 is None
    assert poster.image_geometry_id is None
    assert poster.media_semantic_status == "pending"
    assert poster.media_semantic_reason_code == "display_identity_changed"
    assert poster.focal_x is None and poster.focal_y is None
    assert poster.safe_crop is False
    assert poster.thumbnail_256_url is None and poster.thumbnail_512_url is None
    assert job is not None


@pytest.mark.asyncio
async def test_strict_cdn_gate_does_not_project_unmaterialized_source_url(
    tmp_path, monkeypatch
) -> None:
    monkeypatch.setenv("EVENT_MEDIA_REQUIRE_CDN", "1")

    async def fail_materialize(_candidate) -> bool:
        return False

    monkeypatch.setattr(
        event_media, "materialize_event_media_candidate_to_cdn", fail_materialize
    )
    db = Database(str(tmp_path / "db.sqlite"))
    await db.init()
    async with db.get_session() as session:
        event = _event()
        session.add(event)
        await session.commit()
        await session.refresh(event)
        await _apply_posters(
            session,
            event.id,
            [PosterCandidate(catbox_url="https://source.example/poster.jpg")],
        )
        await session.commit()
        await session.refresh(event)
        row = (
            await session.execute(
                select(EventPoster).where(EventPoster.event_id == event.id)
            )
        ).scalar_one()

    assert row.review_status == PENDING_REVIEW
    assert row.review_reason == "cdn_mirror_pending"
    assert event.photo_urls == []
    assert event.photo_count == 0


@pytest.mark.asyncio
async def test_recovered_unavailable_poster_is_reopened_and_projected(
    tmp_path, monkeypatch
) -> None:
    monkeypatch.setenv("EVENT_MEDIA_REQUIRE_CDN", "1")
    db = Database(str(tmp_path / "db.sqlite"))
    await db.init()
    source_url = "https://source.example/recovered.jpg"
    cdn_url = "https://static.kenigevents.ru/p/dh16/aa/recovered.webp"

    async def recover(candidate) -> bool:
        candidate.supabase_url = cdn_url
        candidate.supabase_path = "p/dh16/aa/recovered.webp"
        return True

    monkeypatch.setattr(
        event_media, "materialize_event_media_candidate_to_cdn", recover
    )
    async with db.get_session() as session:
        event = _event()
        session.add(event)
        await session.commit()
        await session.refresh(event)
        session.add(
            EventPoster(
                event_id=int(event.id),
                catbox_url=source_url,
                poster_hash=hashlib.sha256(f"url:{source_url}".encode()).hexdigest(),
                review_status="unavailable",
                review_reason="download_unavailable",
            )
        )
        await session.commit()
        await _apply_posters(
            session,
            event.id,
            [PosterCandidate(catbox_url=source_url)],
        )
        await session.commit()
        await session.refresh(event)
        row = (
            await session.execute(
                select(EventPoster).where(EventPoster.event_id == event.id)
            )
        ).scalar_one()
        geometry_job = (
            await session.execute(
                select(JobOutbox).where(
                    JobOutbox.event_id == event.id,
                    JobOutbox.task == JobTask.event_media_review,
                )
            )
        ).scalar_one_or_none()

    assert row.review_status == APPROVED
    assert row.supabase_url == cdn_url
    assert event.photo_urls == [cdn_url]
    assert geometry_job is not None


@pytest.mark.asyncio
async def test_pair_reviewer_uses_standard_json_schema_transport(monkeypatch) -> None:
    captured: dict[str, object] = {}

    class FakeSession:
        async def commit(self) -> None:
            return None

    class FakeGoogleAIClient:
        def __init__(self, **_kwargs):
            pass

        async def generate_content_async(self, **kwargs):
            captured.update(kwargs)
            return (
                json.dumps(
                    {
                        "decision": "distinct",
                        "duplicate_kind": "none",
                        "confidence": 0.99,
                        "semantic_conflict": False,
                        "canonical_side": "either",
                        "reason_code": "different_photos",
                    }
                ),
                None,
            )

    import google_ai
    import main

    monkeypatch.setattr(event_media, "compute_global_ssim", lambda *_args: 0.5)
    monkeypatch.setattr(google_ai, "GoogleAIClient", FakeGoogleAIClient)
    monkeypatch.setattr(google_ai, "SecretsProvider", lambda: object())
    monkeypatch.setattr(main, "get_supabase_client", lambda: None)
    result = await event_media._call_reviewer(
        event=_event(),
        left=EventPoster(event_id=1, poster_hash="left", review_status=APPROVED),
        right=EventPoster(event_id=1, poster_hash="right", review_status=PENDING_REVIEW),
        left_media=DownloadedPoster(event_media.prepare_consumer_jpeg(_png_bytes(metadata="left"), max_side=1200), "image/jpeg", "https://example/left.png"),
        right_media=DownloadedPoster(event_media.prepare_consumer_jpeg(_png_bytes(metadata="right"), max_side=1200), "image/jpeg", "https://example/right.png"),
        model="gemini-3.1-flash-lite-preview",
        session=FakeSession(),
    )

    assert result and result["decision"] == "distinct"
    config = captured["generation_config"]
    assert isinstance(config, dict)
    assert config["response_json_schema"] == event_media._REVIEW_SCHEMA
    assert "response_schema" not in config
    for part in captured["prompt"][1:]:
        assert part["inline_data"]["mime_type"] == "image/jpeg"
        with Image.open(io.BytesIO(part["inline_data"]["data"])) as image:
            assert max(image.size) <= 1600


@pytest.mark.asyncio
async def test_smart_update_quarantines_second_image_and_projects_only_approved(tmp_path) -> None:
    db = Database(str(tmp_path / "db.sqlite"))
    await db.init()
    async with db.get_session() as session:
        event = _event()
        session.add(event)
        await session.commit()
        await session.refresh(event)

        added, _urls, _preview, _rejected, changed = await _apply_posters(
            session,
            event.id,
            [
                PosterCandidate(supabase_url="https://static.example/one.webp", sha256="1" * 64),
                PosterCandidate(supabase_url="https://static.example/two.webp", sha256="2" * 64),
            ],
        )
        await session.commit()
        await session.refresh(event)
        rows = list(
            (
                await session.execute(
                    select(EventPoster).where(EventPoster.event_id == event.id).order_by(EventPoster.id)
                )
            ).scalars().all()
        )
        reviews = list(
            (
                await session.execute(
                    select(EventMediaPairReview).where(EventMediaPairReview.event_id == event.id)
                )
            ).scalars().all()
        )
        jobs = list(
            (
                await session.execute(
                    select(JobOutbox).where(
                        JobOutbox.event_id == event.id,
                        JobOutbox.task == JobTask.event_media_review,
                    )
                )
            ).scalars().all()
        )

    assert added == 2
    assert changed is True
    assert [row.review_status for row in rows] == [APPROVED, PENDING_REVIEW]
    assert event.photo_urls == ["https://static.example/one.webp"]
    assert event.photo_count == 1
    assert len(reviews) == 1
    assert len(jobs) == 1


@pytest.mark.asyncio
async def test_review_frontier_does_not_eagerly_create_pending_pair_matrix(tmp_path) -> None:
    db = Database(str(tmp_path / "db.sqlite"))
    await db.init()
    async with db.get_session() as session:
        event = _event()
        session.add(event)
        await session.commit()
        await session.refresh(event)
        await _apply_posters(
            session,
            event.id,
            [
                PosterCandidate(supabase_url=f"https://static.example/{idx}.webp", sha256=str(idx) * 64)
                for idx in (1, 2, 3)
            ],
        )
        await session.commit()
        reviews = list(
            (
                await session.execute(
                    select(EventMediaPairReview).where(EventMediaPairReview.event_id == event.id)
                )
            ).scalars().all()
        )
    assert len(reviews) == 2  # One seed edge per candidate, no candidate-pair matrix.


@pytest.mark.asyncio
async def test_exact_content_reimport_merges_without_new_review(tmp_path) -> None:
    db = Database(str(tmp_path / "db.sqlite"))
    await db.init()
    digest = hashlib.sha256(b"same").hexdigest()
    async with db.get_session() as session:
        event = _event()
        session.add(event)
        await session.commit()
        await session.refresh(event)
        await _apply_posters(
            session,
            event.id,
            [PosterCandidate(catbox_url="https://cdn.example/source.jpg", sha256=digest)],
        )
        await _apply_posters(
            session,
            event.id,
            [PosterCandidate(supabase_url="https://static.example/managed.webp", sha256=digest)],
        )
        await session.commit()
        rows = list(
            (
                await session.execute(select(EventPoster).where(EventPoster.event_id == event.id))
            ).scalars().all()
        )
        reviews = list(
            (
                await session.execute(
                    select(EventMediaPairReview).where(EventMediaPairReview.event_id == event.id)
                )
            ).scalars().all()
        )

    assert len(rows) == 1
    assert rows[0].review_status == APPROVED
    # Candidate/source identity stays in poster_hash. raw_sha256 is reserved
    # for exact bytes actually served by the managed display URL.
    assert rows[0].poster_hash == digest
    assert rows[0].raw_sha256 is None
    assert rows[0].supabase_url == "https://static.example/managed.webp"
    assert reviews == []


@pytest.mark.asyncio
async def test_pending_and_duplicate_rows_never_leak_through_gallery_resolver(tmp_path) -> None:
    db = Database(str(tmp_path / "db.sqlite"))
    await db.init()
    async with db.get_session() as session:
        event = _event()
        session.add(event)
        await session.commit()
        await session.refresh(event)
        session.add_all(
            [
                EventPoster(
                    event_id=event.id,
                    poster_hash="a",
                    supabase_url="https://static.example/a.webp",
                    review_status=APPROVED,
                ),
                EventPoster(
                    event_id=event.id,
                    poster_hash="b",
                    supabase_url="https://static.example/b.webp",
                    review_status=PENDING_REVIEW,
                ),
                EventPoster(
                    event_id=event.id,
                    poster_hash="c",
                    supabase_url="https://static.example/c.webp",
                    review_status=DUPLICATE,
                ),
            ]
        )
        await session.commit()
        urls = await get_event_gallery_urls(session, event.id, legacy_fallback=False)

    assert urls == ["https://static.example/a.webp"]


@pytest.mark.asyncio
async def test_legacy_fallback_cannot_republish_quarantined_ledger(tmp_path) -> None:
    db = Database(str(tmp_path / "db.sqlite"))
    await db.init()
    async with db.get_session() as session:
        event = _event()
        event.photo_urls = ["https://legacy.example/must-not-leak.jpg"]
        event.photo_count = 1
        session.add(event)
        await session.commit()
        await session.refresh(event)
        session.add(
            EventPoster(
                event_id=event.id,
                poster_hash="pending-only",
                supabase_url="https://static.example/pending.webp",
                review_status=PENDING_REVIEW,
            )
        )
        await session.commit()
        urls = await get_event_gallery_urls(session, event.id, legacy_fallback=True)
    assert urls == []


@pytest.mark.parametrize("optimize", [0, 1])
def test_vk_backfill_recipe_replays_only_accepted_wall_ids(tmp_path, monkeypatch, capsys, optimize):
    """Exercise the coordinator's exact runbook with a local wall and real approved rows."""
    import asyncio
    from copy import deepcopy
    import main

    db = Database(str(tmp_path / "accepted.sqlite"))
    monkeypatch.setattr(main, "Database", lambda _: db)
    monkeypatch.setattr(main, "VK_EVENTS_GROUP_ID", "1")
    urls = [f"https://static.example/{letter}.jpg" for letter in "abc"]
    # Four complete grids are controls. The old carousel has no cue and an outdated cache.
    event_ids = [2, 4, 6, 8, 9, 10]
    now = int(main.datetime.now(main.timezone.utc).timestamp())

    def photos(ids):
        return [{"type": "photo", "photo": {"owner_id": -1, "id": n}} for n in ids]

    wall = {n: {"owner_id": -1, "id": n, "date": now - i, "can_edit": 1, "text": f"event {n}",
                "primary_attachments_mode": "carousel" if n == 9 else "grid",
                "attachments": photos([1, 2, 3] if n == 9 else [1] if n == 10 else [1, 2])} for i, n in enumerate(event_ids)}

    async def seed():
        await db.init()
        async with db.get_session() as session:
            for n in event_ids:
                ev = _event()
                ev.id, ev.photo_urls, ev.source_vk_post_url = n, urls[:2], f"https://vk.com/wall-1_{n}"
                session.add(ev)
                await session.flush()
                for i, url in enumerate(urls if n == 9 else urls[:2]):
                    session.add(EventPoster(event_id=n, poster_hash=f"p{n}-{i}", catbox_url=url,
                                            review_status=APPROVED))
            await session.commit()

    asyncio.run(seed())
    scans, uploads, writes, reads = [], [], [], []

    async def api(method, **params):
        if method == "wall.get":
            scans.append(method)
            return {"response": {"items": list(wall.values())}}
        assert method == "wall.getById"
        reads.append(params["posts"])
        item = wall[int(params["posts"].split("_")[1])]
        return {"items": [deepcopy(item)], "reaction_sets": []}

    async def upload(group, ordered, n, db, bot):
        uploads.append((n, list(ordered)))
        return [f"photo868977531_{n * 10 + i}" for i in range(len(ordered))], main._vk_event_gallery_mode(n, len(ordered))

    async def internal_api(method, params, *_args, **_kwargs):
        if method == "wall.getById":
            return {"response": [wall[int(params["posts"].split("_")[1])]]}
        assert method == "wall.edit"
        n = int(params["post_id"])
        assert params["message"] == wall[n]["text"]
        writes.append(n)
        new_ids = [int(ref.split("_")[1]) + 1000 for ref in params["attachments"].split(",")]
        wall[n]["attachments"] = photos(new_ids)
        wall[n].pop("primary_attachments_mode", None)
        return {"response": {"post_id": n}}

    monkeypatch.setattr(main, "vk_api", api)
    monkeypatch.setattr(main, "_vk_api", internal_api)
    monkeypatch.setattr(main, "_vk_user_token", lambda: "fixture")
    monkeypatch.setattr(main, "_upload_vk_event_gallery", upload)
    report = Path(__file__).resolve().parents[1] / "docs/reports/incidents/INC-2026-11-10-vk-event-multiphoto.md"
    python = report.read_text().split("cat <<'PY'\n", 1)[1].split("\nPY\n", 1)[0]
    recipe = compile(python, str(report), "exec", optimize=optimize)
    with pytest.raises(RuntimeError, match="Пустая квитанция"):
        exec(recipe, {"accepted": []})
    assert not scans and not uploads and not writes
    exec(recipe, {"accepted": None})
    first_run = capsys.readouterr()
    assert "контрольных совпадений 4" in first_run.err
    accepted = [json.loads(line) for line in first_run.out.splitlines()]
    assert [row["ref"] for row in accepted] == ["-1_9", "-1_10"]
    assert accepted[0]["ids"] == ["photo-1_1090", "photo-1_1091", "photo-1_1092"]
    assert uploads == [(9, urls), (10, urls[:2])] and writes == [9, 10]
    reads.clear()
    exec(recipe, {"accepted": accepted})
    assert reads == ["-1_9", "-1_10"] and len(scans) == 1
    assert len(uploads) == 2 and writes == [9, 10] and not capsys.readouterr().out

    # A receipt from the first live run held upload IDs instead of wall IDs.
    stale = {**accepted[0], "ids": ["photo868977531_90", "photo868977531_91", "photo868977531_92"]}
    with pytest.raises(RuntimeError, match="-1_9"):
        exec(recipe, {"accepted": [stale]})
    assert len(uploads) == 2 and writes == [9, 10]

    # The check is read-only even if a subsequent editor replaces an accepted frame.
    wall[9]["attachments"].reverse()
    with pytest.raises(RuntimeError, match="-1_9"):
        exec(recipe, {"accepted": accepted})
    assert len(uploads) == 2 and writes == [9, 10]


def test_vk_carousel_cover_keeps_poster_edges_and_hint_in_wall_crop():
    import main
    from PIL import ImageOps

    poster = Image.new("RGB", (815, 1600), "#202020")
    poster.paste("green", (0, 0, poster.width, 45))
    poster.paste("red", (0, poster.height - 45, poster.width, poster.height))
    source = io.BytesIO()
    poster.save(source, "PNG")
    with Image.open(io.BytesIO(main._vk_carousel_cover(source.getvalue()))) as cover:
        wall = ImageOps.fit(cover, (815, 1222))
        assert wall.getpixel((400, 12))[1] > 100
        assert wall.crop((300, 1060, 500, 1210)).getextrema()[0][1] > 220
        # The cue is the only white ink in this fixture.
        assert wall.crop((0, 1160, 815, 1222)).convert("L").getextrema()[1] > 220



@pytest.mark.parametrize("label", ["листай", "Похожие события"])
def test_vk_carousel_wide_cover_keeps_edges_and_cue_in_landscape_wall_frame(label):
    import main
    from PIL import ImageOps

    poster = Image.new("RGB", (1600, 570), "#202020")
    poster.paste("green", (0, 0, 40, 570))
    poster.paste("red", (1560, 0, 1600, 570))
    source = io.BytesIO()
    poster.save(source, "PNG")
    with Image.open(io.BytesIO(main._vk_carousel_cover(source.getvalue(), label))) as cover:
        assert cover.size == (1600, 900)
        wall = ImageOps.fit(cover, (1600, 900))
        assert wall.getpixel((10, 300))[1] > 100
        assert wall.getpixel((1590, 300))[0] > 220
        # Label and arrow are the only white ink in their footer regions.
        assert wall.crop((900, 660, 1440, 810)).convert("L").getextrema()[1] > 220
        assert wall.crop((1510, 690, 1570, 790)).convert("L").getextrema()[1] > 220


def test_vk_carousel_square_source_keeps_existing_frame():
    import main

    source = io.BytesIO()
    Image.new("RGB", (800, 800), "#204060").save(source, "PNG")
    with Image.open(io.BytesIO(main._vk_carousel_cover(source.getvalue()))) as cover:
        assert cover.size == (800, 876)
        assert max(abs(a - b) for a, b in zip(cover.getpixel((400, 400)), (32, 64, 96))) < 3


def test_vk_carousel_cover_composites_transparency_and_bounds_jpeg_decode(monkeypatch):
    import main
    from PIL import JpegImagePlugin

    source = Image.new("RGBA", (80, 60))
    source.paste((0, 0, 0, 255), (20, 15, 60, 45))
    png = io.BytesIO()
    source.save(png, "PNG")
    with Image.open(io.BytesIO(main._vk_carousel_cover(png.getvalue()))) as cover:
        assert cover.getpixel((4, 4))[0] > 245 and cover.getpixel((40, 30))[0] < 10
        assert cover.height > source.height

    jpeg = io.BytesIO()
    Image.new("RGB", (6000, 4000), "white").save(jpeg, "JPEG")
    payload = jpeg.getvalue()
    original_load = JpegImagePlugin.JpegImageFile.load

    def bounded_load(image, *args, **kwargs):
        assert image.width * image.height <= 20_000_000
        return original_load(image, *args, **kwargs)

    monkeypatch.setattr(JpegImagePlugin.JpegImageFile, "load", bounded_load)
    with Image.open(io.BytesIO(main._vk_carousel_cover(payload))) as cover:
        assert cover.width <= 1600 and cover.height > cover.width * 2 / 3
        cover.load()
    with Image.open(io.BytesIO(payload)) as original:
        assert original.size == (6000, 4000)


@pytest.mark.parametrize(("event_id", "layout"), [(100, "grid"), (101, "carousel")])
@pytest.mark.parametrize("primary_error", [503, 429, 401, "rpd", "rpm", "tpm"])
@pytest.mark.asyncio
async def test_initial_vk_gallery_publish_has_no_automatic_edit_replay(event_id, layout, primary_error, tmp_path, monkeypatch):
    from unittest.mock import AsyncMock
    import main

    db = Database(str(tmp_path / "gallery.sqlite"))
    await db.init()
    first, mirror, second = (f"https://static.example/{name}.png" for name in ("a", "copy", "b"))
    original = _pattern_png_bytes()
    async with db.get_session() as session:
        event = _event()
        event.id, event.date = event_id, "2099-06-01"
        session.add(event)
        await session.flush()
        for url, image in [(first, original), (mirror, original), (second, _pattern_png_bytes(invert=True))]:
            await _apply_posters(session, event_id, [
                PosterCandidate(catbox_url=url, sha256=hashlib.sha256(image).hexdigest())
            ])
        rows = list((await session.execute(
            select(EventPoster).where(EventPoster.event_id == event_id).order_by(EventPoster.id)
        )).scalars())
        assert len(rows) == 2
        assert [row.review_status for row in rows] == [APPROVED, PENDING_REVIEW]
        first_poster_id = rows[0].id
        await session.commit()

    async def download(poster):
        return DownloadedPoster(
            original if poster.id == first_poster_id else _pattern_png_bytes(invert=True),
            "image/png", poster.catbox_url,
        )

    import google_ai
    from google_ai.exceptions import ProviderError, RateLimitError
    from sqlalchemy import text
    provider_models = []

    class FakeGoogleAIClient:
        def __init__(self, **kwargs):
            assert kwargs["consumer"] == "event_media_review"
            assert kwargs["reserve_overflow_key_envs"] == []

        async def generate_content_async(self, **kwargs):
            assert self.allow_reserve_fallback is False
            assert self.allow_local_limiter_fallback is False
            assert self.allow_local_limiter_on_reserve_error is False
            model = kwargs["model"]
            if model == "models/gemma-4-31b-it":
                config = kwargs["generation_config"]
                assert "response_json_schema" not in config
                assert config["response_schema"] == {
                    k: v for k, v in event_media._REVIEW_SCHEMA.items() if k != "additionalProperties"
                }
            provider_models.append(model)
            if len(provider_models) == 1 and isinstance(primary_error, str):
                # A rejected quota reservation did not send anything to the provider.
                raise RateLimitError(blocked_reason=primary_error, model=model)
            if kwargs.get("attempt_observer"):
                kwargs["attempt_observer"]({"requested_model": model})
            if len(provider_models) == 1:
                raise ProviderError(error_type="ServerError", status_code=primary_error,
                                    retryable=primary_error in (503, 429))
            return json.dumps(dict(decision="distinct", duplicate_kind="none", confidence=0.99,
                semantic_conflict=False, canonical_side="either", reason_code="different_photos")), None

    monkeypatch.setattr(event_media, "_download_poster", download)
    monkeypatch.setattr(google_ai, "GoogleAIClient", FakeGoogleAIClient)
    monkeypatch.setattr(google_ai, "SecretsProvider", lambda: object())
    monkeypatch.setattr(main, "get_supabase_client", lambda: None)
    # The obsolete local counter must not block normal review after 100 calls.
    async with db.get_session() as session:
        await session.execute(text("INSERT INTO event_media_review_usage(day,stage,calls) "
            "VALUES (:day,'primary',100)"),
            {"day": event_media.datetime.now(event_media.timezone.utc).date().isoformat()})
        await session.commit()
    await review_next_event_media_pair(event_id, db)
    async with db.get_session() as session:
        pair = (await session.execute(select(EventMediaPairReview).where(
            EventMediaPairReview.event_id == event_id,
        ))).scalar_one()
        if primary_error in (503, "rpd"):
            assert pair.status == "resolved" and pair.last_error is None
            assert pair.escalation_model == "models/gemma-4-31b-it"
            assert pair.provider_calls == (1 if primary_error == "rpd" else 2)
            assert provider_models == ["gemini-3.1-flash-lite", "models/gemma-4-31b-it"]
        else:
            assert pair.status == "deferred"
            expected_error = "RateLimitError" if isinstance(primary_error, str) else "ProviderError"
            assert expected_error in pair.last_error
            assert pair.escalation_model is None
            assert pair.provider_calls == (0 if isinstance(primary_error, str) else 1)
        assert pair.attempts == 1
        if primary_error not in (503, "rpd"):
            pair.next_run_at = event_media.datetime.now(event_media.timezone.utc)
        await session.commit()
    if primary_error not in (503, "rpd"):
        await review_next_event_media_pair(event_id, db)
    async with db.get_session() as session:
        event = await session.get(Event, event_id)
        await session.refresh(event)
        urls = list(event.photo_urls)
        assert len(urls) == 2 and urls[1] == second
        # This fixture calls the pair helper directly, outside the outbox worker.
        # Reflect its completed media work before exercising VK-only dispatch.
        for job in (await session.execute(select(JobOutbox).where(
            JobOutbox.event_id == event_id, JobOutbox.task == JobTask.event_media_review,
        ))).scalars():
            job.status = main.JobStatus.done
            session.add(job)
        await session.commit()

    for key, value in {"VK_EVENTS_GROUP_ID": "1", "VK_USER_TOKEN": "fixture", "VK_PHOTOS_ENABLED": True,
                       "VK_MAX_ATTACHMENTS": 10}.items():
        monkeypatch.setattr(main, key, value)
    monkeypatch.setattr(main, "_vk_user_token", lambda: "fixture")
    monkeypatch.setattr(main, "choose_vk_actor", lambda *_: [main.VkActor("user", "fixture", "user")])
    slot = int(main.datetime.now(main.timezone.utc).timestamp()) + 3600
    monkeypatch.setattr(main, "_reserve_vk_postponed_publish_date", AsyncMock(return_value=slot))
    monkeypatch.setattr(main, "_resolve_vk_postponed_wall_id_any_actor", AsyncMock(return_value=9))
    wall = {"id": 9, "can_edit": 1}
    writes, uploads = [], []
    unavailable = set()
    replacement = "https://static.example/c.png"
    source_ids = {url: index for index, url in enumerate([*urls, replacement], start=1)}

    async def api(method, params=None, *args, **kwargs):
        if method == "wall.getById":
            return {"response": {"items": [wall]}}
        assert method in ("wall.post", "wall.edit")
        ids = params["attachments"].split(",")
        assert ids[0] == "photo-1_1"
        assert params["primary_attachments_mode"] == layout
        if method == "wall.post":
            assert params["publish_date"] == slot
            wall["date"] = slot
        else:
            assert (params["owner_id"], params["post_id"]) == ("-1", "9")
            assert params["publish_date"] == slot and params["message"] == wall["text"]
        writes.append(method)
        wall.update(text=params["message"], primary_attachments_mode=layout, attachments=[
            {"type": "photo", "photo": {"owner_id": -1, "id": int(ref.split("_")[1])}} for ref in ids
        ])
        return {"response": {"post_id": 9} if method == "wall.post" else 1}

    async def upload(group_id, url, *args, swipe_hint=False):
        uploads.append((source_ids[url], swipe_hint))
        if url in unavailable:
            return None
        if swipe_hint:
            with Image.open(io.BytesIO(main._vk_carousel_cover(original))) as cover:
                assert cover.width == 64 and cover.height > 48
                assert cover.getpixel((5, 10))[0] > 245 and cover.getpixel((50, 10))[0] < 10
                assert cover.crop((0, 48, cover.width, cover.height)).convert("L").getextrema()[1] > 100
        return f"photo-1_{source_ids[url]}"

    monkeypatch.setattr(main, "_vk_api", api)
    monkeypatch.setattr(main, "vk_api", api)
    monkeypatch.setattr(main, "upload_vk_photo", upload)
    # The media worker must fan out an ordinary runnable VK outbox job.
    assert await main._run_due_jobs_once(
        db, None, only_event=event_id, allowed_tasks={JobTask.vk_sync},
    ) == 1
    async with db.get_session() as session:
        managed = await session.get(Event, event_id)
        assert managed.source_vk_post_url == "https://vk.com/wall-1_9"
        initial_hash = managed.vk_source_hash
    assert writes == ["wall.post"]
    assert sorted(uploads) == [(1, layout == "carousel"), (2, False)]
    # Later missing/wrong media and a source gallery replacement do not edit
    # an already-created announcement or manufacture an applied hash.
    wall["attachments"].pop()
    wall["primary_attachments_mode"] = "grid" if layout == "carousel" else "carousel"
    async with db.get_session() as session:
        row = (await session.execute(select(EventPoster).where(
            EventPoster.event_id == event_id, EventPoster.catbox_url == second,
        ))).scalar_one()
        row.catbox_url = replacement
        await session.flush()
        await event_media.sync_event_gallery_projection(session, event_id)
        await session.commit()
    writes.clear()
    uploads.clear()
    await main.job_sync_vk_source_post(event_id, db, None)
    await main.job_sync_vk_source_post(event_id, db, None)
    assert writes == [] and uploads == []
    async with db.get_session() as session:
        assert (await session.get(Event, event_id)).vk_source_hash == initial_hash
    await db.engine.dispose()


@pytest.mark.asyncio
async def test_confirmed_duplicate_upgrades_approved_thumbnail_and_runs_vk(tmp_path, monkeypatch):
    from unittest.mock import AsyncMock
    import main

    db = Database(str(tmp_path / "fullres.sqlite"))
    await db.init()
    small, full = (f"https://static.example/{name}.png" for name in ("small", "full"))
    payloads = {}
    for url, size in [(small, (366, 450)), (full, (1800, 900))]:
        with Image.open(io.BytesIO(_pattern_png_bytes())) as image:
            out = io.BytesIO()
            image.resize(size).save(out, format="PNG")
            payloads[url] = out.getvalue()

    async def download(poster):
        return DownloadedPoster(payloads[poster.supabase_url], "image/png", poster.supabase_url)

    async def reviewer(**kwargs):
        kwargs["attempt_observer"]({"requested_model": kwargs["model"]})
        return dict(decision="duplicate", duplicate_kind="mirror_reencode", confidence=0.99,
                    semantic_conflict=False, canonical_side="either", reason_code="same_poster")

    monkeypatch.setattr(event_media, "_download_poster", download)
    monkeypatch.setattr(event_media, "_call_reviewer", reviewer)
    async with db.get_session() as session:
        event = _event()
        event.date = "2099-06-01"
        session.add(event)
        await session.flush()
        event_id = event.id
        await _apply_posters(session, event_id, [PosterCandidate(
            supabase_url=url, sha256=hashlib.sha256(payloads[url]).hexdigest(),
        ) for url in (small, full)])
        await session.commit()
        posters = (await session.execute(select(EventPoster).where(
            EventPoster.event_id == event_id).order_by(EventPoster.id))).scalars().all()
        assert [p.review_status for p in posters] == [APPROVED, PENDING_REVIEW]

    assert await review_next_event_media_pair(event_id, db)
    async with db.get_session() as session:
        event = await session.get(Event, event_id)
        rows = (await session.execute(select(EventPoster).where(
            EventPoster.event_id == event_id).order_by(EventPoster.id))).scalars().all()
        pair = (await session.execute(select(EventMediaPairReview).where(
            EventMediaPairReview.event_id == event_id))).scalar_one()
        assert event.photo_urls == [full]
        assert rows[0].review_status == DUPLICATE and rows[0].duplicate_of_id == rows[1].id
        assert rows[1].review_status == APPROVED and (rows[1].width, rows[1].height) == (1800, 900)
        assert pair.decision == "duplicate" and pair.canonical_poster_id == rows[1].id
        # Direct helper invocation above did not own/complete the queued job.
        for job in (await session.execute(select(JobOutbox).where(
            JobOutbox.event_id == event_id, JobOutbox.task == JobTask.event_media_review,
        ))).scalars():
            job.status = main.JobStatus.done
            session.add(job)
        await session.commit()

    for key, value in {"VK_EVENTS_GROUP_ID": "1", "VK_USER_TOKEN": "fixture",
                       "VK_PHOTOS_ENABLED": True, "VK_MAX_ATTACHMENTS": 10}.items():
        monkeypatch.setattr(main, key, value)
    monkeypatch.setattr(main, "_vk_user_token", lambda: "fixture")
    monkeypatch.setattr(main, "choose_vk_actor", lambda *_: [main.VkActor("user", "fixture", "user")])
    slot = int(main.datetime.now(main.timezone.utc).timestamp()) + 3600
    monkeypatch.setattr(main, "_reserve_vk_postponed_publish_date", AsyncMock(return_value=slot))
    monkeypatch.setattr(main, "_resolve_vk_postponed_wall_id_any_actor", AsyncMock(return_value=5))
    wall, uploads = {"id": 5}, []

    async def api(method, params=None, *args, **kwargs):
        if method == "wall.getById":
            return {"response": {"items": [wall]}}
        assert method == "wall.post"
        wall.update(text=params["message"], date=params["publish_date"], attachments=params["attachments"])
        return {"response": {"post_id": 5}}

    async def upload(group, url, *args, **kwargs):
        uploads.append(url)
        return "photo-1_2"

    monkeypatch.setattr(main, "_vk_api", api)
    monkeypatch.setattr(main, "vk_api", api)
    monkeypatch.setattr(main, "upload_vk_photo", upload)
    assert await main._run_due_jobs_once(db, None, only_event=event_id,
                                       allowed_tasks={JobTask.vk_sync}) == 1
    assert uploads == [full] and wall["attachments"] == "photo-1_2"
    await db.close()


@pytest.mark.asyncio
async def test_rejected_poster_pair_does_not_spend_or_block_candidate(tmp_path):
    db = Database(str(tmp_path / "excluded.sqlite"))
    await db.init()
    async with db.get_session() as session:
        event = _event()
        session.add(event)
        await session.flush()
        posters = [EventPoster(event_id=event.id, poster_hash=str(i),
                   supabase_url=f"https://static.example/{i}.png", review_status=status)
                   for i, status in enumerate([APPROVED, "rejected", PENDING_REVIEW])]
        session.add_all(posters)
        await session.flush()
        stale = EventMediaPairReview(event_id=event.id, left_poster_id=posters[1].id,
            right_poster_id=posters[2].id, context_hash="stale", pair_input_hash="stale",
            status="deferred", attempts=1, provider_calls=0)
        session.add(stale)
        await session.flush()
        await event_media.ensure_event_media_reviews(session, event.id)
        await session.refresh(stale)
        assert stale.status == "cancelled" and stale.provider_calls == 0
        active = (await session.execute(select(EventMediaPairReview).where(
            EventMediaPairReview.event_id == event.id,
            EventMediaPairReview.status == "pending",
        ))).scalar_one()
        active.status, active.decision = "resolved", "distinct"
        await session.flush()
        assert await event_media._reconcile_pending_posters(session, event.id) == 1
        assert posters[2].review_status == APPROVED
    await db.close()


@pytest.mark.asyncio
async def test_exact_pixel_duplicate_is_resolved_without_provider_call(tmp_path, monkeypatch) -> None:
    db = Database(str(tmp_path / "db.sqlite"))
    await db.init()
    payloads = {
        "https://static.example/a.png": _png_bytes(metadata="left"),
        "https://static.example/b.png": _png_bytes(metadata="right"),
    }

    async def fake_download(poster: EventPoster) -> DownloadedPoster:
        url = str(poster.supabase_url)
        return DownloadedPoster(payloads[url], "image/png", url)

    async def forbidden_provider(**_kwargs):
        raise AssertionError("pixel-exact duplicates must not spend an LLM call")

    monkeypatch.setattr(event_media, "_download_poster", fake_download)
    monkeypatch.setattr(event_media, "_call_reviewer", forbidden_provider)
    async with db.get_session() as session:
        event = _event()
        session.add(event)
        await session.commit()
        await session.refresh(event)
        event_id = int(event.id)
        await _apply_posters(
            session,
            event_id,
            [
                PosterCandidate(supabase_url="https://static.example/a.png", sha256="a" * 64),
                PosterCandidate(supabase_url="https://static.example/b.png", sha256="b" * 64),
            ],
        )
        await session.commit()

    assert await review_next_event_media_pair(event_id, db) is False
    async with db.get_session() as session:
        rows = list(
            (
                await session.execute(
                    select(EventPoster).where(EventPoster.event_id == event_id).order_by(EventPoster.id)
                )
            ).scalars().all()
        )
        review = (
            await session.execute(
                select(EventMediaPairReview).where(EventMediaPairReview.event_id == event_id)
            )
        ).scalar_one()
        event = await session.get(Event, event_id)

    assert [row.review_status for row in rows] == [APPROVED, DUPLICATE]
    assert review.status == "resolved"
    assert review.decision == "duplicate"
    assert review.reason_code == "pixel_sha256_equal"
    assert review.provider_calls == 0
    assert event.photo_urls == ["https://static.example/a.png"]


@pytest.mark.asyncio
async def test_final_distinct_pair_promotes_and_enqueues_geometry_accumulation(
    tmp_path, monkeypatch
) -> None:
    db = Database(str(tmp_path / "final-pair-geometry.sqlite"))
    await db.init()
    payloads = {
        "https://static.example/a.png": _pattern_png_bytes(invert=False),
        "https://static.example/b.png": _pattern_png_bytes(invert=True),
    }

    async def fake_download(poster: EventPoster) -> DownloadedPoster:
        url = str(poster.supabase_url)
        return DownloadedPoster(payloads[url], "image/png", url)

    async def distinct_reviewer(**_kwargs):
        return {
            "decision": "distinct",
            "duplicate_kind": "none",
            "confidence": 0.99,
            "semantic_conflict": False,
            "canonical_side": "either",
            "reason_code": "different_photos",
        }

    monkeypatch.setattr(event_media, "_download_poster", fake_download)
    monkeypatch.setattr(event_media, "_call_reviewer", distinct_reviewer)
    async with db.get_session() as session:
        event = _event()
        session.add(event)
        await session.flush()
        event_id = int(event.id)
        await _apply_posters(
            session,
            event_id,
            [
                PosterCandidate(
                    supabase_url="https://static.example/a.png", sha256="a" * 64
                ),
                PosterCandidate(
                    supabase_url="https://static.example/b.png", sha256="b" * 64
                ),
            ],
        )
        await session.flush()
        rows = (
            await session.execute(
                select(EventPoster)
                .where(EventPoster.event_id == event_id)
                .order_by(EventPoster.id)
            )
        ).scalars().all()
        first_fp = compute_image_fingerprints(payloads[str(rows[0].supabase_url)])
        assert first_fp is not None
        geometry = EventImageGeometry(
            pixel_sha256=first_fp.pixel_sha256,
            model=event_media.image_geometry_model(),
            prompt_version=event_media.IMAGE_GEOMETRY_PROMPT_VERSION,
            status="classified",
        )
        session.add(geometry)
        await session.flush()
        rows[0].pixel_sha256 = first_fp.pixel_sha256
        rows[0].image_geometry_id = int(geometry.id)
        for job in (
            await session.execute(
                select(JobOutbox).where(JobOutbox.event_id == event_id)
            )
        ).scalars().all():
            await session.delete(job)
        await session.commit()
        second_id = int(rows[1].id)

    await review_next_event_media_pair(event_id, db)
    async with db.get_session() as session:
        second = await session.get(EventPoster, second_id)
        jobs = (
            await session.execute(
                select(JobOutbox).where(
                    JobOutbox.event_id == event_id,
                    JobOutbox.task == JobTask.event_media_review,
                )
            )
        ).scalars().all()
        candidate_id = await event_media._next_geometry_candidate_id(
            session, event_id
        )

    await db.engine.dispose()
    assert second.review_status == APPROVED
    assert candidate_id == second_id
    assert len(jobs) == 1


@pytest.mark.asyncio
async def test_pair_review_does_not_reclaim_third_rows_raw_sha(
    tmp_path, monkeypatch
) -> None:
    db = Database(str(tmp_path / "pair-third-raw-owner.sqlite"))
    await db.init()
    payloads = {
        "https://static.example/a.png": _pattern_png_bytes(invert=False),
        "https://static.example/b.png": _pattern_png_bytes(invert=True),
    }

    async def fake_download(poster: EventPoster) -> DownloadedPoster:
        url = str(poster.supabase_url)
        return DownloadedPoster(payloads[url], "image/png", url)

    async def distinct_reviewer(**_kwargs):
        return {
            "decision": "distinct",
            "duplicate_kind": "none",
            "confidence": 0.99,
            "semantic_conflict": False,
            "canonical_side": "either",
            "reason_code": "different_photos",
        }

    monkeypatch.setattr(event_media, "_download_poster", fake_download)
    monkeypatch.setattr(event_media, "_call_reviewer", distinct_reviewer)
    first_fp = compute_image_fingerprints(payloads["https://static.example/a.png"])
    assert first_fp is not None
    async with db.get_session() as session:
        event = _event()
        session.add(event)
        await session.flush()
        event_id = int(event.id)
        await _apply_posters(
            session,
            event_id,
            [
                PosterCandidate(
                    supabase_url="https://static.example/a.png", sha256="a" * 64
                ),
                PosterCandidate(
                    supabase_url="https://static.example/b.png", sha256="b" * 64
                ),
            ],
        )
        session.add(
            EventPoster(
                event_id=event_id,
                poster_hash="historical-raw-owner",
                supabase_url="https://static.example/historical.webp",
                raw_sha256=first_fp.raw_sha256,
                review_status=DUPLICATE,
            )
        )
        await session.commit()

    await review_next_event_media_pair(event_id, db)
    async with db.get_session() as session:
        rows = (
            await session.execute(
                select(EventPoster)
                .where(EventPoster.event_id == event_id)
                .order_by(EventPoster.id)
            )
        ).scalars().all()

    await db.engine.dispose()
    assert rows[0].raw_sha256 is None
    assert rows[2].raw_sha256 == first_fp.raw_sha256


@pytest.mark.asyncio
async def test_semantic_conflict_rejects_candidate_without_manual_queue(tmp_path, monkeypatch) -> None:
    db = Database(str(tmp_path / "db.sqlite"))
    await db.init()
    payloads = {
        "https://static.example/right.png": _pattern_png_bytes(invert=False),
        "https://static.example/wrong.png": _pattern_png_bytes(invert=True),
    }
    with Image.open(io.BytesIO(payloads["https://static.example/wrong.png"])) as image:
        out = io.BytesIO()
        image.resize((1800, 900)).save(out, format="PNG")
        payloads["https://static.example/wrong.png"] = out.getvalue()

    async def fake_download(poster: EventPoster) -> DownloadedPoster:
        url = str(poster.supabase_url)
        return DownloadedPoster(payloads[url], "image/png", url)

    async def semantic_reviewer(**_kwargs):
        return {
            "decision": "distinct",
            "duplicate_kind": "none",
            "confidence": 0.99,
            "semantic_conflict": True,
            "canonical_side": "left",
            "reason_code": "right_unrelated_to_event",
        }

    monkeypatch.setattr(event_media, "_download_poster", fake_download)
    monkeypatch.setattr(event_media, "_call_reviewer", semantic_reviewer)
    async with db.get_session() as session:
        event = _event()
        session.add(event)
        await session.commit()
        await session.refresh(event)
        event_id = int(event.id)
        await _apply_posters(
            session,
            event_id,
            [
                PosterCandidate(supabase_url="https://static.example/right.png", sha256="a" * 64),
                PosterCandidate(supabase_url="https://static.example/wrong.png", sha256="b" * 64),
            ],
        )
        await session.commit()

    await review_next_event_media_pair(event_id, db)
    async with db.get_session() as session:
        rows = list(
            (
                await session.execute(
                    select(EventPoster).where(EventPoster.event_id == event_id).order_by(EventPoster.id)
                )
            ).scalars().all()
        )
        event = await session.get(Event, event_id)
    assert [row.review_status for row in rows] == [APPROVED, "rejected"]
    assert rows[1].width > rows[0].width
    assert event.photo_urls == ["https://static.example/right.png"]


@pytest.mark.asyncio
async def test_review_status_migration_is_one_time_and_restart_safe(tmp_path) -> None:
    path = tmp_path / "legacy.sqlite"
    con = sqlite3.connect(path)
    con.execute(
        """
        create table eventposter(
            id integer primary key,
            event_id integer not null,
            catbox_url text,
            poster_hash text not null,
            updated_at timestamp
        )
        """
    )
    con.execute(
        "insert into eventposter(id, event_id, catbox_url, poster_hash, updated_at) values(1, 1, 'u', 'h', CURRENT_TIMESTAMP)"
    )
    con.commit()
    con.close()

    db = Database(str(path))
    await db.init()
    con = sqlite3.connect(path)
    assert con.execute("select review_status from eventposter where id=1").fetchone()[0] == APPROVED
    con.execute("update eventposter set review_status=? where id=1", (PENDING_REVIEW,))
    con.commit()
    con.close()

    await db.init()
    con = sqlite3.connect(path)
    assert con.execute("select review_status from eventposter where id=1").fetchone()[0] == PENDING_REVIEW
    con.close()


@pytest.mark.asyncio
async def test_stale_running_pair_review_is_returned_to_automatic_retry(tmp_path) -> None:
    db = Database(str(tmp_path / "db.sqlite"))
    await db.init()
    now = event_media.datetime.now(event_media.timezone.utc)
    async with db.get_session() as session:
        event = _event()
        session.add(event)
        await session.commit()
        await session.refresh(event)
        left = EventPoster(
            event_id=int(event.id),
            poster_hash="left-stale",
            supabase_url="https://static.example/left.webp",
            review_status=APPROVED,
        )
        right = EventPoster(
            event_id=int(event.id),
            poster_hash="right-stale",
            supabase_url="https://static.example/right.webp",
            review_status=PENDING_REVIEW,
        )
        session.add(left)
        session.add(right)
        await session.commit()
        await session.refresh(left)
        await session.refresh(right)
        review = EventMediaPairReview(
            event_id=int(event.id),
            left_poster_id=int(left.id),
            right_poster_id=int(right.id),
            context_hash="ctx-stale",
            pair_input_hash="pair-stale",
            status="running",
            attempts=1,
            updated_at=now - event_media.timedelta(minutes=20),
            next_run_at=now - event_media.timedelta(minutes=20),
        )
        session.add(review)
        await session.commit()

        recovered = await event_media._recover_stale_running_reviews(
            session, int(event.id), now=now
        )
        await session.commit()
        await session.refresh(review)

    assert recovered == 1
    assert review.status == "deferred"
    assert review.decision == "uncertain"
    assert review.reason_code == "automatic_running_recovered"
    assert review.last_error == "interrupted_running_review"
    assert review.attempts == 1
    recovered_run_at = review.next_run_at
    if recovered_run_at.tzinfo is None:
        recovered_run_at = recovered_run_at.replace(tzinfo=event_media.timezone.utc)
    assert recovered_run_at == now


@pytest.mark.asyncio
async def test_exact_display_url_is_resolved_before_recovered_pair_download(tmp_path) -> None:
    db = Database(str(tmp_path / "db.sqlite"))
    await db.init()
    now = event_media.datetime.now(event_media.timezone.utc)
    shared_url = "https://static.example/shared.webp"
    async with db.get_session() as session:
        event = _event()
        session.add(event)
        await session.commit()
        await session.refresh(event)
        left = EventPoster(
            event_id=int(event.id),
            poster_hash="left-same-url",
            supabase_url=shared_url,
            review_status=APPROVED,
            display_order=0,
        )
        right = EventPoster(
            event_id=int(event.id),
            poster_hash="right-same-url",
            supabase_url=shared_url,
            review_status=PENDING_REVIEW,
            display_order=1,
        )
        session.add(left)
        session.add(right)
        await session.commit()
        await session.refresh(left)
        await session.refresh(right)
        review = EventMediaPairReview(
            event_id=int(event.id),
            left_poster_id=int(left.id),
            right_poster_id=int(right.id),
            context_hash="ctx-same-url",
            pair_input_hash="pair-same-url",
            status="deferred",
            attempts=1,
            updated_at=now,
            next_run_at=now,
        )
        session.add(review)
        await session.commit()

        created = await event_media.ensure_event_media_reviews(session, int(event.id))
        await event_media.sync_event_gallery_projection(session, int(event.id))
        await session.commit()
        await session.refresh(left)
        await session.refresh(right)
        await session.refresh(review)
        await session.refresh(event)

    assert created == 0
    assert left.review_status == APPROVED
    assert right.review_status == DUPLICATE
    assert right.duplicate_of_id == left.id
    assert right.review_reason == "exact_display_url_duplicate"
    assert review.status == "cancelled"
    assert review.decision == "duplicate"
    assert review.reason_code == "exact_display_url_duplicate"
    assert event.photo_urls == [shared_url]
    assert event.photo_count == 1


def test_production_media_writers_are_restricted_to_the_gate() -> None:
    root = Path(__file__).resolve().parents[1]
    allowed = {
        root / "smart_event_update.py",
        root / "event_media.py",
        root / "scripts" / "apply_event_media_audit_cleanup.py",
        root / "scripts" / "backfill_catbox_posters_to_yandex.py",
        root / "scripts" / "stage_event_media_review_backfill.py",
    }
    offenders: list[str] = []
    for path in root.rglob("*.py"):
        if any(part in {".git", ".venv", "tests", "alembic"} for part in path.parts):
            continue
        text = path.read_text(encoding="utf-8", errors="ignore")
        if "EventPoster(" in text and path not in allowed and path.name != "models.py":
            offenders.append(str(path.relative_to(root)))
    assert offenders == []


def test_audit_cleanup_marks_only_confirmed_telegram_duplicate_for_priority(
    tmp_path,
) -> None:
    audit_dir = tmp_path / "audit"
    audit_dir.mkdir()
    (audit_dir / "inventory.jsonl").write_text(
        json.dumps(
            {
                "event": {"id": 1, "title": "t", "date": "2026-08-01"},
                "static_gallery": [],
            }
        )
        + "\n",
        encoding="utf-8",
    )
    (audit_dir / "visual-review.csv").write_text(
        "event_id,confirmed_duplicate_groups,classification,visual_review_status\n"
        '1,"[]",legitimate_distinct,reviewed_complete\n',
        encoding="utf-8",
    )
    (audit_dir / "downloaded-media-manifest.json").write_text(
        json.dumps({"items": []}), encoding="utf-8"
    )
    (audit_dir / "public-telegram-surfaces.json").write_text(
        json.dumps([{"event_id": 1, "duplicate_visible": True}]), encoding="utf-8"
    )

    script = (
        Path(__file__).resolve().parents[1]
        / "scripts"
        / "apply_event_media_audit_cleanup.py"
    )
    spec = importlib.util.spec_from_file_location("apply_event_media_audit_cleanup", script)
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)

    plan = module.build_plan(audit_dir)

    assert plan["events"][0]["telegram_duplicate_visible"] is True


@pytest.mark.asyncio
async def test_backfill_stages_legacy_multi_image_event_without_deleting_evidence(tmp_path) -> None:
    db_path = tmp_path / "db.sqlite"
    db = Database(str(db_path))
    await db.init()
    async with db.get_session() as session:
        event = _event()
        event.date = "2026-08-01"
        session.add(event)
        await session.commit()
        await session.refresh(event)
        event_id = int(event.id)
        session.add_all(
            [
                EventPoster(
                    event_id=event_id,
                    poster_hash="legacy-a",
                    supabase_url="https://static.example/a.webp",
                    review_status=APPROVED,
                ),
                EventPoster(
                    event_id=event_id,
                    poster_hash="legacy-b",
                    supabase_url="https://static.example/b.webp",
                    review_status=APPROVED,
                ),
            ]
        )
        event.photo_urls = ["https://static.example/a.webp", "https://static.example/b.webp"]
        event.photo_count = 2
        session.add(event)
        await session.commit()

    script = Path(__file__).resolve().parents[1] / "scripts" / "stage_event_media_review_backfill.py"
    spec = importlib.util.spec_from_file_location("stage_event_media_review_backfill", script)
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    con = sqlite3.connect(db_path)
    con.row_factory = sqlite3.Row
    result = module.stage(con, current_date="2026-07-13", apply=True)
    con.commit()
    statuses = con.execute(
        "select review_status from eventposter where event_id=? order by id", (event_id,)
    ).fetchall()
    projection = con.execute(
        "select photo_urls, photo_count from event where id=?", (event_id,)
    ).fetchone()
    jobs = con.execute(
        "select task, next_run_at from joboutbox where event_id=? and status='pending'", (event_id,)
    ).fetchall()
    backup_count = con.execute(
        f"select count(*) from {module.BACKUP_PREFIX}_eventposter where event_id=?",
        (event_id,),
    ).fetchone()[0]
    con.close()

    assert result["staged_events"] == 1
    assert [row[0] for row in statuses] == [APPROVED, PENDING_REVIEW]
    assert json.loads(projection[0]) == ["https://static.example/a.webp"]
    assert projection[1] == 1
    job_tasks = {row[0] for row in jobs}
    assert all("T" not in str(row[1]) for row in jobs)
    assert "event_media_review" in job_tasks
    assert "static_site_build" in job_tasks
    assert not {"telegraph_build", "vk_sync", "tg_event_publish"} & job_tasks
    assert result["public_projection_changed_events"] == 1
    assert result["public_rebuild_jobs"] == {
        "telegraph_build": 0,
        "vk_sync": 0,
        "tg_event_publish": 0,
        "static_site_build": 1,
    }
    assert backup_count == 2

    # Once the automatic reviewer has accepted the pending row, a recurring
    # backfill pass must not quarantine that decision again.
    con = sqlite3.connect(db_path)
    con.execute(
        "update eventposter set review_status='approved', review_reason='automated_pair_distinct', reviewed_at=CURRENT_TIMESTAMP where event_id=? and review_status='pending_review'",
        (event_id,),
    )
    con.commit()
    con.row_factory = sqlite3.Row
    rerun = module.stage(con, current_date="2026-07-13", apply=False)
    con.close()
    assert rerun["staged_events"] == 0


@pytest.mark.asyncio
async def test_exact_cdn_thumbnail_backfill_preserves_display_bytes(monkeypatch) -> None:
    monkeypatch.setenv("EVENT_MEDIA_REQUIRE_CDN", "1")
    monkeypatch.setenv("PUBLIC_ASSET_BASE_URL", "https://static.kenigevents.ru")
    image = Image.new("RGB", (64, 48))
    image.putdata([((x * 31 + y * 7) % 256, (x * 13) % 256, (y * 23) % 256)
                   for y in range(48) for x in range(64)])
    buffer = io.BytesIO()
    image.save(buffer, format="PNG")
    original = prepare_image_for_supabase(buffer.getvalue()).webp_bytes
    digest = hashlib.sha256(original).hexdigest()
    path = f"p/image/v2/{digest[:2]}/{digest}.webp"
    url = f"https://static.kenigevents.ru/{path}"
    uploads = []

    def download(requested, **kwargs):
        assert requested == url
        return DownloadedPoster(original, "image/webp", requested)

    def upload(data, *, object_path, **kwargs):
        uploads.append((object_path, data))
        return f"https://static.kenigevents.ru/{object_path}"

    monkeypatch.setattr(event_media, "_download_url", download)
    monkeypatch.setattr("yandex_storage.upload_yandex_public_bytes", upload)
    poster = EventPoster(
        event_id=1, poster_hash="a" * 64, supabase_url=url,
        supabase_path=path, raw_sha256=digest, review_status=APPROVED,
        image_geometry_id=42, media_semantic_status="classified",
        pixel_sha256=compute_image_fingerprints(original).pixel_sha256,
    )
    for _ in range(2):
        assert await event_media.materialize_event_media_candidate_to_cdn(poster)
        assert poster.supabase_url == url
        assert poster.raw_sha256 == digest
        assert poster.image_geometry_id == 42
        assert poster.media_semantic_status == "classified"
        assert poster.thumbnail_256_url and poster.thumbnail_512_url
    assert uploads[0] == (path, original)
    assert len(uploads) == 3  # First backfill only; second pass is already complete.


@pytest.mark.parametrize("authority, expected_host", [
    ("янтарьхолл.рф:8443", "xn--80awafglm0a6dza.xn--p1ai:8443"),
    ("example.com:8443", "example.com:8443"),
    ("[2001:db8::1]:8443", "[2001:db8::1]:8443"),
    ("user:pass@ЯНТАРЬХОЛЛ.РФ:8443", "xn--80awafglm0a6dza.xn--p1ai:8443"),
])
def test_media_download_encodes_international_host_and_path(monkeypatch, authority, expected_host):
    requests = []

    def open_url(request, *, timeout):
        # Exercise the HTTP host/selector boundary without network access.
        request.host.encode("ascii")
        request.selector.encode("ascii")
        requests.append(request)
        response = io.BytesIO(b"poster")
        response.headers = {"Content-Type": "image/jpeg"}
        return response

    monkeypatch.setattr(urllib.request, "urlopen", open_url)
    downloaded = event_media._download_url(
        f"https://{authority}/афиша/1800%20x900.jpg?имя=Гала&x=1%202",
        max_bytes=1024, timeout=1,
    )
    assert downloaded.data == b"poster"
    request = requests[0]
    # urllib retains explicit credentials in .host; the URL authority must preserve them.
    assert request.host == (("user:pass@" if "@" in authority else "") + expected_host)
    assert request.selector == "/%D0%B0%D1%84%D0%B8%D1%88%D0%B0/1800%20x900.jpg?%D0%B8%D0%BC%D1%8F=%D0%93%D0%B0%D0%BB%D0%B0&x=1%202"


@pytest.mark.asyncio
async def test_reviewed_gallery_change_does_not_requeue_done_managed_vk_job(tmp_path, monkeypatch):
    from unittest.mock import AsyncMock
    import main

    db = Database(str(tmp_path / "managed-fanout.sqlite"))
    await db.init()
    monkeypatch.setattr(main, "VK_EVENTS_GROUP_ID", "1")
    # Model the successful provider existence/media probe; the scheduler and
    # outbox writes below are real, including requeue_done admission.
    monkeypatch.setattr(main, "_event_has_existing_managed_vk_post", AsyncMock(return_value=True))
    async with db.get_session() as session:
        ev = _event()
        ev.date = "2099-06-01"
        ev.source_vk_post_url = "https://vk.com/wall-1_5"
        session.add(ev)
        await session.flush()
        event_id = ev.id
        await _apply_posters(session, event_id, [PosterCandidate(
            supabase_url=f"https://static.example/{name}.png", sha256=name,
        ) for name in ("small", "full")])
        session.add(JobOutbox(event_id=event_id, task=JobTask.vk_sync,
                              status=main.JobStatus.done))
        await session.commit()

    async def download(poster):
        return DownloadedPoster(_pattern_png_bytes(invert=poster.display_order == 1),
                                "image/png", poster.supabase_url)

    async def reviewer(**kwargs):
        return dict(decision="distinct", duplicate_kind="none", confidence=0.99,
                    semantic_conflict=False, canonical_side="either", reason_code="different_photos")

    monkeypatch.setattr(event_media, "_download_poster", download)
    monkeypatch.setattr(event_media, "_call_reviewer", reviewer)
    assert await review_next_event_media_pair(event_id, db)
    async with db.get_session() as session:
        ev = await session.get(Event, event_id)
        job = (await session.execute(select(JobOutbox).where(
            JobOutbox.event_id == event_id, JobOutbox.task == JobTask.vk_sync,
        ))).scalar_one()
        assert len(ev.photo_urls) == 2
        assert ev.source_vk_post_url == "https://vk.com/wall-1_5"
        assert job.status == main.JobStatus.done
        job.status = main.JobStatus.done
        await session.commit()
        unchanged_at = job.updated_at

    assert not await review_next_event_media_pair(event_id, db)
    async with db.get_session() as session:
        ev = await session.get(Event, event_id)
        job = (await session.execute(select(JobOutbox).where(
            JobOutbox.event_id == event_id, JobOutbox.task == JobTask.vk_sync,
        ))).scalar_one()
        assert job.status == main.JobStatus.done and job.updated_at == unchanged_at
        assert ev.source_vk_post_url == "https://vk.com/wall-1_5"
    await db.close()


@pytest.mark.asyncio
@pytest.mark.parametrize('postponed', [False, True])
async def test_gallery_edit_preserves_known_postponed_publication_time(monkeypatch, postponed):
    from datetime import datetime, timezone
    import main
    monkeypatch.setattr(main, 'VK_EVENTS_GROUP_ID', '231920894')
    monkeypatch.setattr(main, '_vk_user_token', lambda: 'fixture')
    publication = int(datetime.now(timezone.utc).timestamp()) + (3600 if postponed else -60)
    writes = []
    async def api(method, params, *args, **kwargs):
        if method == 'wall.getById':
            return {'response': {'items': [{'id': 10, 'date': publication,
                'post_type': 'postpone' if postponed else 'post', 'text': 'Old', 'attachments': []}]}}
        assert method == 'wall.edit'
        writes.append(params)
        return {'response': 1}
    monkeypatch.setattr(main, '_vk_api', api)
    assert await main.edit_vk_post('https://vk.com/wall-231920894_10', 'Updated',
                                   attachments=['photo1_1', 'photo1_2'])
    assert len(writes) == 1
    if postponed:
        assert writes[0]['publish_date'] == publication
    else:
        assert 'publish_date' not in writes[0]


@pytest.mark.asyncio
@pytest.mark.parametrize('failure', ['503', 'timeout', 'rpd', 'uncertain'])
@pytest.mark.parametrize('previous_attempts', [0, 2])
@pytest.mark.parametrize('initial_status', ['pending', 'running'])
async def test_pair_retry_uses_existing_media_transient_schedule(tmp_path, monkeypatch, failure, previous_attempts, initial_status):
    from datetime import datetime, timezone, timedelta
    from google_ai.exceptions import ProviderError, RateLimitError
    now = datetime(2026, 11, 13, 12, tzinfo=timezone.utc)
    class Clock(datetime):
        @classmethod
        def now(cls, tz=None): return now
    monkeypatch.setattr(event_media, 'datetime', Clock)
    monkeypatch.setenv('EVENT_MEDIA_ROLE_TRANSIENT_RETRY_SECONDS', '900')
    db = Database(str(tmp_path / 'pair-retry.sqlite'))
    await db.init()
    async with db.get_session() as session:
        event = _event()
        event.date = '2099-01-01'
        session.add(event)
        await session.flush()
        eid = event.id
        await _apply_posters(session, eid, [
            PosterCandidate(catbox_url='https://static.example/a.png', sha256='a' * 64),
            PosterCandidate(catbox_url='https://static.example/b.png', sha256='b' * 64),
        ])
        pair = (await session.execute(select(EventMediaPairReview).where(
            EventMediaPairReview.event_id == eid))).scalar_one()
        pair.attempts = previous_attempts
        pair.status = initial_status
        pair.updated_at = now - timedelta(minutes=11)
        pair.next_run_at = now  # Due in the same fixed clock used by the worker.
        session.add(pair)
        # Match the real outbox invocation: the current media job is leased.
        for job in (await session.execute(select(JobOutbox).where(JobOutbox.event_id == eid))).scalars():
            job.status = JobStatus.running
            session.add(job)
        await session.commit()
    async def download(poster):
        return DownloadedPoster(_pattern_png_bytes(invert=poster.catbox_url.endswith('b.png')),
                                'image/png', poster.catbox_url)
    async def review(**_kwargs):
        if failure == '503':
            raise ProviderError(error_type='ServerError', status_code=503, retryable=True)
        if failure == 'timeout':
            raise ProviderError(error_type='TimeoutError', error_message='call timed out', retryable=True)
        if failure == 'rpd':
            raise RateLimitError(blocked_reason='rpd')
        return dict(decision='uncertain', duplicate_kind='unknown', confidence=0.5,
                    semantic_conflict=False, canonical_side='unknown', reason_code='uncertain')
    monkeypatch.setattr(event_media, '_download_poster', download)
    monkeypatch.setattr(event_media, '_call_reviewer', review)
    try:
        await review_next_event_media_pair(eid, db)
        async with db.get_session() as session:
            pair = (await session.execute(select(EventMediaPairReview).where(
                EventMediaPairReview.event_id == eid))).scalar_one()
            due = pair.next_run_at.replace(tzinfo=timezone.utc)
            assert pair.attempts == previous_attempts + 1
            if failure == 'uncertain' and previous_attempts == 2:
                assert pair.status == 'unresolved'
                return
            assert pair.status == 'deferred'
            assert due == (now + timedelta(minutes=15) if failure in ('503', 'timeout')
                           else datetime(2026, 11, 14, 0, 5, tzinfo=timezone.utc))
            posters = (await session.execute(select(EventPoster).where(EventPoster.event_id == eid))).scalars().all()
            # Optional vision transport failure does not hold source publication.
            assert not any(p.review_status == PENDING_REVIEW for p in posters)
            assert all(p.review_status == APPROVED for p in posters)
            assert any(p.review_reason.startswith('optional_visual_review_') for p in posters)
            jobs = (await session.execute(select(JobOutbox).where(
                JobOutbox.event_id == eid, JobOutbox.task == JobTask.event_media_review,
                JobOutbox.status == JobStatus.pending))).scalars().all()
            assert any(j.next_run_at.replace(tzinfo=timezone.utc) <= due for j in jobs)
    finally:
        await db.engine.dispose()


@pytest.mark.asyncio
async def test_materialization_accepts_source_larger_than_comparison_limit(monkeypatch):
    monkeypatch.setenv("PUBLIC_ASSET_BASE_URL", "https://static.kenigevents.ru")
    original = _png_bytes(metadata="x" * 8_100_000)
    def download(url, *, max_bytes, timeout):
        if len(original) > max_bytes:
            raise ValueError("image_too_large")
        return DownloadedPoster(original, "image/png", url)
    monkeypatch.setattr(event_media, "_download_url", download)
    monkeypatch.setattr("yandex_storage.upload_yandex_public_bytes",
        lambda data, *, object_path, **kw: f"https://static.kenigevents.ru/{object_path}")
    poster = EventPoster(event_id=1, poster_hash="large", catbox_url="https://source.example/large.png")
    assert await event_media.materialize_event_media_candidate_to_cdn(poster)
    assert poster.supabase_url.startswith("https://static.kenigevents.ru/")
    assert poster.catbox_url == "https://source.example/large.png"
    assert (await event_media._download_poster(poster)).data == original


@pytest.mark.asyncio
@pytest.mark.parametrize("codes,expected_failed,expected_status", [
    ([404], 0, "unavailable"),
    ([404, 404], 0, "unavailable"),
    ([503, 404], 1, "pending_review"),
    ([403], 1, "pending_review"),
])
async def test_cdn_missing_source_terminates_without_hiding_transient_failure(
    tmp_path, monkeypatch, codes, expected_failed, expected_status,
):
    import urllib.error
    def download(url, **kw):
        code = codes[0] if url.endswith("original") else codes[-1]
        raise urllib.error.HTTPError(url, code, "test", {}, None)
    monkeypatch.setattr(event_media, "_download_url", download)
    db = Database(str(tmp_path / "missing-source.sqlite"))
    await db.init()
    async with db.get_session() as session:
        event = _event()
        session.add(event)
        await session.flush()
        poster = EventPoster(event_id=event.id, poster_hash="missing",
            catbox_url="https://source.example/original",
            supabase_url="https://source.example/alternate" if len(codes)>1 else None,
            review_status=PENDING_REVIEW, review_reason="cdn_mirror_pending")
        session.add(poster)
        await session.commit()
        updated, failed = await event_media.materialize_event_posters_to_cdn(session, event.id)
        await session.commit()
        assert failed == expected_failed
        assert updated == (1 if expected_status == "unavailable" else 0)
        assert poster.review_status == expected_status
        assert poster.catbox_url == "https://source.example/original"
        if expected_status == "unavailable":
            assert await event_media.materialize_event_posters_to_cdn(session, event.id) == (0, 0)
    await db.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("missing_field", ["catbox_url", "supabase_url"])
async def test_separate_media_jobs_do_not_reimport_unchanged_missing_source(tmp_path, monkeypatch, missing_field):
    import main
    import urllib.error
    from models import EventSource
    monkeypatch.setenv("EVENT_MEDIA_REQUIRE_CDN", "1")
    monkeypatch.setenv("PUBLIC_ASSET_BASE_URL", "https://static.kenigevents.ru")
    monkeypatch.setenv("EVENT_SOURCE_MEDIA_REHYDRATE_ENABLED", "1")
    missing = "https://source.example/missing.jpg"
    fresh = "https://source.example/new.jpg"
    digest = "c" * 64
    display = f"https://static.kenigevents.ru/p/image/v2/cc/{digest}.webp"
    downloads = []
    recovered = False
    add_fresh = False
    source_ready = False
    def download(url, **kw):
        downloads.append(url)
        if url == missing and not recovered:
            raise urllib.error.HTTPError(url, 404, "test", {}, None)
        return DownloadedPoster(_png_bytes(metadata=url), "image/png", url)
    async def fetch(_type, source, **kw):
        if not source_ready or not source.endswith("/1"):
            return []
        return [PosterCandidate(catbox_url=missing)] + ([PosterCandidate(catbox_url=fresh)] if add_fresh else [])
    async def review(*args, **kw):
        return False
    async def schedule(*args, **kw):
        return None
    monkeypatch.setattr(event_media, "_download_url", download)
    monkeypatch.setattr(event_media, "review_next_event_media_pair", review)
    monkeypatch.setattr(main, "_fetch_event_source_poster_candidates", fetch)
    monkeypatch.setattr(main, "schedule_event_update_tasks", schedule)
    monkeypatch.setattr("yandex_storage.upload_yandex_public_bytes",
        lambda data, *, object_path, **kw: f"https://static.kenigevents.ru/{object_path}")
    db = Database(str(tmp_path / "separate-jobs.sqlite"))
    await db.init()
    async with db.get_session() as session:
        event = _event()
        session.add(event)
        await session.flush()
        eid = event.id
        session.add(EventPoster(event_id=eid, poster_hash="survivor", supabase_url=display,
            supabase_path=f"p/image/v2/cc/{digest}.webp", review_status=APPROVED,
            thumbnail_256_url=display, thumbnail_512_url=display))
        session.add(EventPoster(event_id=eid, poster_hash=hashlib.sha256(f"url:{missing}".encode()).hexdigest(),
            **{missing_field: missing}, review_status=PENDING_REVIEW, review_reason="cdn_mirror_pending"))
        for i in range(1, 4):
            session.add(EventSource(event_id=eid, source_type="telegram", source_url=f"https://t.me/test/{i}"))
        await session.commit()
    await main.job_event_media_review(eid, db, None)
    count = downloads.count(missing)
    assert count > 0
    source_ready = True
    await main.job_event_media_review(eid, db, None)
    assert downloads.count(missing) == count
    async with db.get_session() as session:
        rows = (await session.execute(select(EventPoster).where(EventPoster.event_id == eid))).scalars().all()
        assert next(p for p in rows if missing in (p.catbox_url, p.supabase_url)).review_status == "unavailable"
        event = await session.get(Event, eid)
        assert event.photo_urls == [display]
    add_fresh = True
    # The review mock leaves the new source pending: do not mark media ready.
    with pytest.raises(RuntimeError, match="event_media_cdn_materialization_pending"):
        await main.job_event_media_review(eid, db, None)
    assert fresh in downloads
    assert downloads.count(missing) == count
    recovered = True
    async with db.get_session() as session:
        await _apply_posters(session, eid, [PosterCandidate(catbox_url=missing)])
        await session.commit()
        rows = (await session.execute(select(EventPoster).where(EventPoster.event_id == eid))).scalars().all()
        assert next(p for p in rows if p.catbox_url == missing).review_status != "unavailable"
    await db.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("status", ["unresolved", "deferred"])
async def test_gallery_terminal_or_future_review_does_not_reopen(tmp_path, monkeypatch, status):
    from datetime import datetime, timezone, timedelta
    from unittest.mock import AsyncMock
    now = datetime.now(timezone.utc)
    db = Database(str(tmp_path / 'bounded-gallery.sqlite'))
    await db.init()
    monkeypatch.setattr(event_media, '_download_poster', AsyncMock(side_effect=AssertionError('gallery downloaded again')))
    monkeypatch.setattr(event_media, '_classify_event_poster_role', AsyncMock(return_value=False))
    monkeypatch.setattr(event_media, '_next_geometry_candidate_id', AsyncMock(return_value=None))
    try:
        async with db.get_session() as session:
            event = _event()
            session.add(event)
            await session.flush()
            eid = event.id
            await _apply_posters(session, eid, [
                PosterCandidate(catbox_url='https://static.example/a.png', sha256='a' * 64),
                PosterCandidate(catbox_url='https://static.example/b.png', sha256='b' * 64),
            ])
            pair = (await session.execute(select(EventMediaPairReview).where(
                EventMediaPairReview.event_id == eid))).scalar_one()
            pair.status, pair.attempts, pair.next_run_at = status, 3, now + timedelta(hours=2)
            session.add(pair)
            for job in (await session.execute(select(JobOutbox).where(JobOutbox.event_id == eid))).scalars():
                job.status = JobStatus.done
                session.add(job)
            await session.commit()
        for _ in range(2):
            await review_next_event_media_pair(eid, db)
        async with db.get_session() as session:
            pair = (await session.execute(select(EventMediaPairReview).where(
                EventMediaPairReview.event_id == eid))).scalar_one()
            assert (pair.status, pair.attempts) == (status, 3)
            posters = (await session.execute(select(EventPoster).where(EventPoster.event_id == eid))).scalars().all()
            assert len(posters) == 2
            assert {p.catbox_url for p in posters} == {'https://static.example/a.png', 'https://static.example/b.png'}
            pending = (await session.execute(select(JobOutbox).where(
                JobOutbox.event_id == eid, JobOutbox.status == JobStatus.pending))).scalars().all()
            assert len(pending) == int(status == 'deferred')
            if pending:
                assert pending[0].next_run_at.replace(tzinfo=timezone.utc) == now + timedelta(hours=2)
    finally:
        await db.close()
