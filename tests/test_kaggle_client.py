import importlib
import sys
import types
from pathlib import Path

import pytest


class DummyDataset:
    def __init__(self, title=None):
        self.title = title


def _install_dummy_kaggle(monkeypatch):
    dummy_kaggle = types.ModuleType("kaggle")
    dummy_kaggle.__path__ = []

    dummy_api_pkg = types.ModuleType("kaggle.api")
    dummy_api_pkg.__path__ = []

    dummy_api_extended = types.ModuleType("kaggle.api.kaggle_api_extended")

    class DummyKaggleApi:
        def authenticate(self):
            return None

    dummy_api_extended.KaggleApi = DummyKaggleApi
    dummy_api_pkg.kaggle_api_extended = dummy_api_extended
    dummy_kaggle.api = dummy_api_pkg

    monkeypatch.setitem(sys.modules, "kaggle", dummy_kaggle)
    monkeypatch.setitem(sys.modules, "kaggle.api", dummy_api_pkg)
    monkeypatch.setitem(
        sys.modules, "kaggle.api.kaggle_api_extended", dummy_api_extended
    )


def test_normalize_kernel_ref_strips_code_and_owner_leading_slash(monkeypatch):
    _install_dummy_kaggle(monkeypatch)
    module = importlib.import_module("video_announce.kaggle_client")

    assert module._normalize_kernel_ref("/code/richss777/cherryflash-video-lane-1") == (
        "richss777/cherryflash-video-lane-1"
    )
    assert module._normalize_kernel_ref("/richss777/cherryflash-video-lane-1") == (
        "richss777/cherryflash-video-lane-1"
    )


def test_get_kernel_revision_uses_exact_metadata_endpoint(monkeypatch):
    _install_dummy_kaggle(monkeypatch)
    module = importlib.import_module("video_announce.kaggle_client")
    requests = []

    class Metadata:
        ref = "richss777/guide-excursions-monitor"
        current_version_number = 41

    class ExactClient:
        class Kernels:
            class Api:
                def get_kernel(self, request):
                    requests.append((request.user_name, request.kernel_slug))
                    return types.SimpleNamespace(metadata=Metadata())

            kernels_api_client = Api()

        kernels = Kernels()

        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return None

    class StubApi:
        def build_kaggle_client(self):
            return ExactClient()

    client = module.KaggleClient()
    monkeypatch.setattr(client, "_get_api", lambda: StubApi())

    assert client.get_kernel_revision("richss777/guide-excursions-monitor") == 41
    assert requests == [("richss777", "guide-excursions-monitor")]


def test_kaggle_test_skips_max_size(monkeypatch):
    _install_dummy_kaggle(monkeypatch)
    KaggleClient = importlib.import_module("video_announce.kaggle_client").KaggleClient

    called_kwargs = {}

    class StubApi:
        def dataset_list(self, **kwargs):
            nonlocal called_kwargs
            called_kwargs = kwargs
            return [DummyDataset(title="Sample Title")]

    client = KaggleClient()
    monkeypatch.setattr(client, "_get_api", lambda: StubApi())

    result = client.kaggle_test()

    assert result == "Sample Title"
    assert called_kwargs == {"page": 1}


def test_kaggle_test_handles_missing_titles(monkeypatch):
    _install_dummy_kaggle(monkeypatch)
    KaggleClient = importlib.import_module("video_announce.kaggle_client").KaggleClient

    class StubApi:
        def dataset_list(self, **kwargs):
            assert "max_size" not in kwargs
            return [DummyDataset(), DummyDataset(title=None)]

    client = KaggleClient()
    monkeypatch.setattr(client, "_get_api", lambda: StubApi())

    result = client.kaggle_test()

    assert result == "ok (datasets=2)"


def test_dataset_list_files_paginates_until_expected_file_can_be_seen(monkeypatch):
    _install_dummy_kaggle(monkeypatch)
    KaggleClient = importlib.import_module("video_announce.kaggle_client").KaggleClient

    class File:
        def __init__(self, name: str) -> None:
            self.name = name

    class Response:
        def __init__(self, files, next_page_token=None) -> None:
            self.files = files
            self.nextPageToken = next_page_token

    calls: list[tuple[str | None, int]] = []

    class StubApi:
        def dataset_list_files(self, dataset, page_token=None, page_size=20):
            assert dataset == "richss777/cherryflash-session-162"
            calls.append((page_token, page_size))
            if page_token is None:
                return Response([File("Final.png"), File("assets/Akrobat-Bold.otf")], "page-2")
            assert page_token == "page-2"
            return Response([File("payload.json"), File("assets/cherryflash_selection.json")])

    client = KaggleClient()
    monkeypatch.setattr(client, "_get_api", lambda: StubApi())

    files = client.dataset_list_files("richss777/cherryflash-session-162", page_size=20)

    assert [item["name"] for item in files] == [
        "Final.png",
        "assets/Akrobat-Bold.otf",
        "payload.json",
        "assets/cherryflash_selection.json",
    ]
    assert calls == [(None, 20), ("page-2", 20)]


@pytest.mark.asyncio
async def test_await_dataset_ready_waits_until_status_ready_and_payload_visible(monkeypatch):
    _install_dummy_kaggle(monkeypatch)
    module = importlib.import_module("video_announce.kaggle_client")

    class StubClient:
        def __init__(self) -> None:
            self.status_calls = 0
            self.files_calls = 0

        def dataset_status(self, dataset_ref: str) -> str:
            assert dataset_ref == "richss777/cherryflash-session-161"
            self.status_calls += 1
            if self.status_calls == 1:
                return "running"
            return "ready"

        def dataset_list_files(self, dataset_ref: str, *, page_size: int = 20) -> list[dict[str, object]]:
            assert dataset_ref == "richss777/cherryflash-session-161"
            assert page_size >= 20
            self.files_calls += 1
            if self.files_calls == 1:
                return [{"name": "bootstrap.txt"}]
            return [{"name": "payload.json"}, {"name": "assets/cherryflash_selection.json"}]

    meta = await module.await_dataset_ready(
        StubClient(),
        "richss777/cherryflash-session-161",
        timeout_seconds=2,
        poll_interval_seconds=1,
        expected_files=["payload.json"],
    )

    assert meta["status"] == "ready"
    assert "payload.json" in meta["files"]


def test_deploy_kernel_update_retries_without_gpu_on_cherryflash_quota(monkeypatch, tmp_path):
    _install_dummy_kaggle(monkeypatch)
    module = importlib.import_module("video_announce.kaggle_client")
    KaggleClient = module.KaggleClient

    kernel_dir = tmp_path / "CherryFlash"
    kernel_dir.mkdir()
    (kernel_dir / "kernel-metadata.json").write_text(
        """
{
  "id": "richss777/cherryflash",
  "title": "CherryFlash",
  "code_file": "cherryflash.ipynb",
  "language": "python",
  "kernel_type": "notebook",
  "is_private": true,
  "enable_gpu": true,
  "enable_internet": true,
  "dataset_sources": []
}
""".strip(),
        encoding="utf-8",
    )
    (kernel_dir / "cherryflash.ipynb").write_text(
        '{"cells": [], "metadata": {}, "nbformat": 4, "nbformat_minor": 5}',
        encoding="utf-8",
    )

    class Response:
        def __init__(self, *, ref="", version_number=0, error="", invalid_dataset_sources=None):
            self.ref = ref
            self.versionNumber = version_number
            self.error = error
            self.invalidDatasetSources = list(invalid_dataset_sources or [])

    push_gpu_flags: list[bool] = []

    class StubApi:
        def kernels_push(self, folder, timeout=None):
            del timeout
            meta = module.json.loads((Path(folder) / "kernel-metadata.json").read_text(encoding="utf-8"))
            push_gpu_flags.append(bool(meta.get("enable_gpu")))
            if len(push_gpu_flags) == 1:
                return Response(
                    error="Maximum weekly GPU quota of 30.00 hours reached.",
                    invalid_dataset_sources=["richss777/cherryflash-session-200"],
                )
            return Response(ref="/code/richss777/cherryflash", version_number=53)

    client = KaggleClient()
    monkeypatch.setattr(client, "_get_api", lambda: StubApi())
    monkeypatch.setattr(
        module,
        "find_local_kernel",
        lambda kernel_ref: {"path": str(kernel_dir), "slug": "cherryflash", "id": kernel_ref},
    )
    monkeypatch.setattr(module.time, "sleep", lambda _: None)

    result = client.deploy_kernel_update(
        "richss777/cherryflash",
        ["richss777/cherryflash-session-200"],
    )

    assert result == "richss777/cherryflash"
    assert push_gpu_flags == [True, False]


def test_deploy_kernel_update_retries_without_gpu_on_kenigsberg_quota(monkeypatch, tmp_path):
    _install_dummy_kaggle(monkeypatch)
    module = importlib.import_module("video_announce.kaggle_client")
    KaggleClient = module.KaggleClient

    kernel_dir = tmp_path / "KoenigsbergStories"
    kernel_dir.mkdir()
    (kernel_dir / "kernel-metadata.json").write_text(
        """
{
  "id": "richss777/koenigsberg-stories",
  "title": "Koenigsberg Stories",
  "code_file": "koenigsberg_stories.ipynb",
  "language": "python",
  "kernel_type": "notebook",
  "is_private": true,
  "enable_gpu": true,
  "enable_internet": true,
  "dataset_sources": []
}
""".strip(),
        encoding="utf-8",
    )
    (kernel_dir / "koenigsberg_stories.ipynb").write_text(
        '{"cells": [], "metadata": {}, "nbformat": 4, "nbformat_minor": 5}',
        encoding="utf-8",
    )

    class Response:
        def __init__(self, *, ref="", version_number=0, error=""):
            self.ref = ref
            self.versionNumber = version_number
            self.error = error
            self.invalidDatasetSources: list[str] = []

    push_gpu_flags: list[bool] = []

    class StubApi:
        def kernels_push(self, folder, timeout=None):
            del timeout
            meta = module.json.loads((Path(folder) / "kernel-metadata.json").read_text(encoding="utf-8"))
            push_gpu_flags.append(bool(meta.get("enable_gpu")))
            if len(push_gpu_flags) == 1:
                return Response(error="Maximum weekly GPU quota of 30.00 hours reached.")
            return Response(ref="/code/richss777/koenigsberg-stories", version_number=3)

    client = KaggleClient()
    monkeypatch.setattr(client, "_get_api", lambda: StubApi())
    monkeypatch.setattr(
        module,
        "find_local_kernel",
        lambda kernel_ref: {
            "path": str(kernel_dir),
            "slug": "koenigsberg-stories",
            "id": kernel_ref,
        },
    )
    monkeypatch.setattr(module.time, "sleep", lambda _: None)

    result = client.deploy_kernel_update(
        "richss777/koenigsberg-stories",
        ["richss777/kenigsberg-session-1-1777298000"],
    )

    assert result == "richss777/koenigsberg-stories"
    assert push_gpu_flags == [True, False]


def test_deploy_kernel_update_does_not_cpu_fallback_crumple_video(monkeypatch, tmp_path):
    _install_dummy_kaggle(monkeypatch)
    module = importlib.import_module("video_announce.kaggle_client")
    KaggleClient = module.KaggleClient

    kernel_dir = tmp_path / "CrumpleVideo"
    kernel_dir.mkdir()
    (kernel_dir / "kernel-metadata.json").write_text(
        """
{
  "id": "richss777/crumple-video",
  "title": "Crumple Video",
  "code_file": "crumple_video.ipynb",
  "language": "python",
  "kernel_type": "notebook",
  "is_private": true,
  "enable_gpu": false,
  "enable_internet": true,
  "dataset_sources": []
}
""".strip(),
        encoding="utf-8",
    )
    (kernel_dir / "crumple_video.ipynb").write_text(
        '{"cells": [], "metadata": {}, "nbformat": 4, "nbformat_minor": 5}',
        encoding="utf-8",
    )

    class Response:
        ref = ""
        versionNumber = 0
        error = "Maximum weekly GPU quota of 30.00 hours reached."
        invalidDatasetSources: list[str] = []

    push_gpu_flags: list[bool] = []

    class StubApi:
        def kernels_push(self, folder, timeout=None):
            del timeout
            meta = module.json.loads((Path(folder) / "kernel-metadata.json").read_text(encoding="utf-8"))
            push_gpu_flags.append(bool(meta.get("enable_gpu")))
            return Response()

    client = KaggleClient()
    monkeypatch.setattr(client, "_get_api", lambda: StubApi())
    monkeypatch.setattr(
        module,
        "find_local_kernel",
        lambda kernel_ref: {"path": str(kernel_dir), "slug": "crumple-video", "id": kernel_ref},
    )
    monkeypatch.setattr(module.time, "sleep", lambda _: None)

    with pytest.raises(RuntimeError, match="Maximum weekly GPU quota"):
        client.deploy_kernel_update(
            "local:CrumpleVideo",
            ["richss777/video-afisha-session-766"],
        )

    assert push_gpu_flags == [True]


def test_deploy_kernel_update_does_not_resubmit_created_version_with_invalid_sources(monkeypatch, tmp_path):
    _install_dummy_kaggle(monkeypatch)
    module = importlib.import_module("video_announce.kaggle_client")
    KaggleClient = module.KaggleClient

    kernel_dir = tmp_path / "CherryFlash"
    kernel_dir.mkdir()
    (kernel_dir / "kernel-metadata.json").write_text(
        """
{
  "id": "richss777/cherryflash",
  "title": "CherryFlash",
  "code_file": "cherryflash.ipynb",
  "language": "python",
  "kernel_type": "notebook",
  "is_private": true,
  "enable_gpu": false,
  "enable_internet": true,
  "dataset_sources": []
}
""".strip(),
        encoding="utf-8",
    )
    (kernel_dir / "cherryflash.ipynb").write_text(
        '{"cells": [], "metadata": {}, "nbformat": 4, "nbformat_minor": 5}',
        encoding="utf-8",
    )

    class Response:
        def __init__(self, *, ref="", version_number=0, error="", invalid_dataset_sources=None):
            self.ref = ref
            self.versionNumber = version_number
            self.error = error
            self.invalidDatasetSources = list(invalid_dataset_sources or [])

    calls = {"count": 0}

    class StubApi:
        def kernels_push(self, folder, timeout=None):
            del folder, timeout
            calls["count"] += 1
            if calls["count"] == 1:
                return Response(
                    ref="/code/richss777/cherryflash",
                    version_number=53,
                    invalid_dataset_sources=["richss777/cherryflash-session-201"],
                )
            return Response(ref="/code/richss777/cherryflash", version_number=54)

    client = KaggleClient()
    monkeypatch.setattr(client, "_get_api", lambda: StubApi())
    monkeypatch.setattr(
        module,
        "find_local_kernel",
        lambda kernel_ref: {"path": str(kernel_dir), "slug": "cherryflash", "id": kernel_ref},
    )
    monkeypatch.setattr(module.time, "sleep", lambda _: None)

    with pytest.raises(RuntimeError, match="rejected dataset sources"):
        client.deploy_kernel_update(
            "richss777/cherryflash",
            ["richss777/cherryflash-session-201"],
        )

    assert calls["count"] == 1


def test_deploy_kernel_update_prunes_stale_cherryflash_session_sources(monkeypatch, tmp_path):
    _install_dummy_kaggle(monkeypatch)
    module = importlib.import_module("video_announce.kaggle_client")
    KaggleClient = module.KaggleClient

    kernel_dir = tmp_path / "CherryFlash"
    kernel_dir.mkdir()
    (kernel_dir / "kernel-metadata.json").write_text(
        """
{
  "id": "richss777/cherryflash",
  "title": "CherryFlash",
  "code_file": "cherryflash.ipynb",
  "language": "python",
  "kernel_type": "notebook",
  "is_private": true,
  "enable_gpu": true,
  "enable_internet": true,
  "dataset_sources": [
    "richss777/cherryflash-session-192-1777189467",
    "richss777/crumple-video-story-secrets-cipher"
  ]
}
""".strip(),
        encoding="utf-8",
    )
    (kernel_dir / "cherryflash.ipynb").write_text(
        '{"cells": [], "metadata": {}, "nbformat": 4, "nbformat_minor": 5}',
        encoding="utf-8",
    )
    pushed_sources: list[str] = []

    class Response:
        ref = "/code/richss777/cherryflash"
        versionNumber = 77
        error = ""
        invalidDatasetSources: list[str] = []

    class StubApi:
        def kernels_push(self, folder, timeout=None):
            del timeout
            meta = module.json.loads((Path(folder) / "kernel-metadata.json").read_text(encoding="utf-8"))
            pushed_sources.extend(meta["dataset_sources"])
            return Response()

    client = KaggleClient()
    monkeypatch.setattr(client, "_get_api", lambda: StubApi())
    monkeypatch.setattr(
        module,
        "find_local_kernel",
        lambda kernel_ref: {"path": str(kernel_dir), "slug": "cherryflash", "id": kernel_ref},
    )
    monkeypatch.setattr(module.time, "sleep", lambda _: None)

    result = client.deploy_kernel_update(
        "richss777/cherryflash",
        ["richss777/cherryflash-session-219-1777298000"],
    )

    assert result == "richss777/cherryflash"
    assert pushed_sources == [
        "richss777/crumple-video-story-secrets-cipher",
        "richss777/cherryflash-session-219-1777298000",
    ]


def test_deploy_kernel_update_can_push_local_source_to_lane_target(monkeypatch, tmp_path):
    _install_dummy_kaggle(monkeypatch)
    module = importlib.import_module("video_announce.kaggle_client")
    KaggleClient = module.KaggleClient

    kernel_dir = tmp_path / "CherryFlash"
    kernel_dir.mkdir()
    (kernel_dir / "kernel-metadata.json").write_text(
        """
{
  "id": "richss777/cherryflash",
  "title": "CherryFlash",
  "code_file": "cherryflash.ipynb",
  "language": "python",
  "kernel_type": "notebook",
  "is_private": true,
  "enable_gpu": false,
  "enable_internet": true,
  "dataset_sources": [
    "richss777/cherryflash-session-old"
  ]
}
""".strip(),
        encoding="utf-8",
    )
    (kernel_dir / "cherryflash.ipynb").write_text(
        '{"cells": [], "metadata": {}, "nbformat": 4, "nbformat_minor": 5}',
        encoding="utf-8",
    )
    pushed_meta: dict = {}

    class Response:
        ref = "/code/richss777/cherryflash-video1"
        versionNumber = 78
        error = ""
        invalidDatasetSources: list[str] = []

    class StubApi:
        def kernels_push(self, folder, timeout=None):
            del timeout
            pushed_meta.update(
                module.json.loads(
                    (Path(folder) / "kernel-metadata.json").read_text(encoding="utf-8")
                )
            )
            return Response()

    client = KaggleClient()
    monkeypatch.setattr(client, "_get_api", lambda: StubApi())
    monkeypatch.setattr(
        module,
        "find_local_kernel",
        lambda kernel_ref: {"path": str(kernel_dir), "slug": "cherryflash", "id": kernel_ref},
    )
    monkeypatch.setattr(module.time, "sleep", lambda _: None)

    result = client.deploy_kernel_update(
        "local:CherryFlash",
        ["richss777/cherryflash-session-220"],
        target_kernel_ref="richss777/cherryflash-video1",
    )

    assert result == "richss777/cherryflash-video1"
    assert pushed_meta["id"] == "richss777/cherryflash-video1"
    assert pushed_meta["slug"] == "cherryflash-video1"
    assert pushed_meta["title"] == "cherryflash-video1"
    assert pushed_meta["dataset_sources"] == ["richss777/cherryflash-session-220"]


def test_quota_remaining_seconds_from_raw_parses_kaggle_duration_strings(monkeypatch):
    _install_dummy_kaggle(monkeypatch)
    module = importlib.import_module("video_announce.kaggle_client")

    remaining = module._quota_remaining_seconds_from_raw(
        {
            "gpuQuota": {
                "timeUsed": "108146.341s",
                "timeReserved": "0s",
                "totalTimeAllowed": "108000s",
            }
        }
    )

    assert remaining == pytest.approx(-146.341)


def test_kaggle_kernel_exists_treats_wrong_slug_as_missing(monkeypatch):
    _install_dummy_kaggle(monkeypatch)
    module = importlib.import_module("video_announce.kaggle_client")

    class StubApi:
        def kernels_status(self, ref):
            raise RuntimeError(
                f"Cannot access kernel '{ref}' (Permission 'kernels.get' was denied). "
                "The most likely cause is a wrong kernel slug."
            )

    assert module._kaggle_kernel_exists(StubApi(), "richss777/missing-lane") is False


def test_deploy_kernel_update_creates_missing_lane_target_cpu_first_when_gpu_quota_exhausted(
    monkeypatch,
    tmp_path,
):
    _install_dummy_kaggle(monkeypatch)
    module = importlib.import_module("video_announce.kaggle_client")
    KaggleClient = module.KaggleClient

    kernel_dir = tmp_path / "CherryFlash"
    kernel_dir.mkdir()
    (kernel_dir / "kernel-metadata.json").write_text(
        """
{
  "id": "richss777/cherryflash",
  "title": "CherryFlash",
  "code_file": "cherryflash.ipynb",
  "language": "python",
  "kernel_type": "notebook",
  "is_private": true,
  "enable_gpu": true,
  "enable_internet": true,
  "machine_shape": "NvidiaTeslaT4",
  "dataset_sources": [
    "richss777/cherryflash-session-old"
  ]
}
""".strip(),
        encoding="utf-8",
    )
    (kernel_dir / "cherryflash.ipynb").write_text(
        '{"cells": [], "metadata": {}, "nbformat": 4, "nbformat_minor": 5}',
        encoding="utf-8",
    )
    pushed_meta: dict = {}

    class Response:
        ref = "/code/richss777/cherryflash-video1"
        versionNumber = 79
        error = ""
        invalidDatasetSources: list[str] = []

    class StubApi:
        def kernels_push(self, folder, timeout=None):
            del timeout
            pushed_meta.update(
                module.json.loads(
                    (Path(folder) / "kernel-metadata.json").read_text(encoding="utf-8")
                )
            )
            return Response()

    client = KaggleClient()
    monkeypatch.setattr(client, "_get_api", lambda: StubApi())
    monkeypatch.setattr(
        module,
        "find_local_kernel",
        lambda kernel_ref: {"path": str(kernel_dir), "slug": "cherryflash", "id": kernel_ref},
    )
    monkeypatch.setattr(module.time, "sleep", lambda _: None)
    monkeypatch.setattr(module, "_kaggle_kernel_exists", lambda _api, _ref: False)
    monkeypatch.setattr(module, "_read_gpu_quota_remaining_seconds", lambda _api: -1.0)

    result = client.deploy_kernel_update(
        "local:CherryFlash",
        ["richss777/cherryflash-session-221"],
        target_kernel_ref="richss777/cherryflash-video1",
        machine_shape="NvidiaTeslaT4",
    )

    assert result == "richss777/cherryflash-video1"
    assert pushed_meta["id"] == "richss777/cherryflash-video1"
    assert pushed_meta["enable_gpu"] is False
    assert "machine_shape" not in pushed_meta
    assert pushed_meta["dataset_sources"] == ["richss777/cherryflash-session-221"]


def test_deploy_kernel_update_prunes_stale_kenigsberg_session_sources(monkeypatch, tmp_path):
    _install_dummy_kaggle(monkeypatch)
    module = importlib.import_module("video_announce.kaggle_client")
    KaggleClient = module.KaggleClient

    kernel_dir = tmp_path / "KoenigsbergStories"
    kernel_dir.mkdir()
    (kernel_dir / "kernel-metadata.json").write_text(
        """
{
  "id": "richss777/koenigsberg-stories",
  "title": "Koenigsberg Stories",
  "code_file": "koenigsberg_stories.ipynb",
  "language": "python",
  "kernel_type": "notebook",
  "is_private": true,
  "enable_gpu": true,
  "enable_internet": true,
  "dataset_sources": [
    "richss777/kenigsberg-session-99-1777189467",
    "richss777/koenigsberg19191940",
    "richss777/koenigsberg-winter",
    "richss777/koenigsberg-music"
  ]
}
""".strip(),
        encoding="utf-8",
    )
    (kernel_dir / "koenigsberg_stories.ipynb").write_text(
        '{"cells": [], "metadata": {}, "nbformat": 4, "nbformat_minor": 5}',
        encoding="utf-8",
    )
    pushed_sources: list[str] = []

    class Response:
        ref = "/code/richss777/koenigsberg-stories"
        versionNumber = 7
        error = ""
        invalidDatasetSources: list[str] = []

    class StubApi:
        def kernels_push(self, folder, timeout=None):
            del timeout
            meta = module.json.loads((Path(folder) / "kernel-metadata.json").read_text(encoding="utf-8"))
            pushed_sources.extend(meta["dataset_sources"])
            return Response()

    client = KaggleClient()
    monkeypatch.setattr(client, "_get_api", lambda: StubApi())
    monkeypatch.setattr(
        module,
        "find_local_kernel",
        lambda kernel_ref: {
            "path": str(kernel_dir),
            "slug": "koenigsberg-stories",
            "id": kernel_ref,
        },
    )
    monkeypatch.setattr(module.time, "sleep", lambda _: None)

    result = client.deploy_kernel_update(
        "richss777/koenigsberg-stories",
        ["richss777/kenigsberg-session-100-1777298000"],
    )

    assert result == "richss777/koenigsberg-stories"
    assert pushed_sources == [
        "richss777/koenigsberg19191940",
        "richss777/koenigsberg-winter",
        "richss777/koenigsberg-music",
        "richss777/kenigsberg-session-100-1777298000",
    ]


def test_deploy_kernel_update_prunes_stale_crumple_publish_only_session_sources(monkeypatch, tmp_path):
    _install_dummy_kaggle(monkeypatch)
    module = importlib.import_module("video_announce.kaggle_client")
    KaggleClient = module.KaggleClient

    kernel_dir = tmp_path / "CrumpleStoryPublishOnly"
    kernel_dir.mkdir()
    (kernel_dir / "kernel-metadata.json").write_text(
        """
{
  "id": "richss777/crumple-story-publish-only",
  "title": "Crumple Story Publish Only",
  "code_file": "publish_only.py",
  "language": "python",
  "kernel_type": "script",
  "is_private": true,
  "enable_gpu": false,
  "enable_internet": true,
  "dataset_sources": [
    "richss777/crumple-story-publish-session-676-1777189467",
    "richss777/crumple-video-story-secrets-cipher"
  ]
}
""".strip(),
        encoding="utf-8",
    )
    (kernel_dir / "publish_only.py").write_text("print('ok')\n", encoding="utf-8")
    pushed_sources: list[str] = []

    class Response:
        ref = "/code/richss777/crumple-story-publish-only"
        versionNumber = 8
        error = ""
        invalidDatasetSources: list[str] = []

    class StubApi:
        def kernels_push(self, folder, timeout=None):
            del timeout
            meta = module.json.loads((Path(folder) / "kernel-metadata.json").read_text(encoding="utf-8"))
            pushed_sources.extend(meta["dataset_sources"])
            return Response()

    client = KaggleClient()
    monkeypatch.setattr(client, "_get_api", lambda: StubApi())
    monkeypatch.setattr(
        module,
        "find_local_kernel",
        lambda kernel_ref: {
            "path": str(kernel_dir),
            "slug": "crumple-story-publish-only",
            "id": kernel_ref,
        },
    )
    monkeypatch.setattr(module.time, "sleep", lambda _: None)

    result = client.deploy_kernel_update(
        "richss777/crumple-story-publish-only",
        ["richss777/crumple-story-publish-session-677-1777298000"],
    )

    assert result == "richss777/crumple-story-publish-only"
    assert pushed_sources == [
        "richss777/crumple-video-story-secrets-cipher",
        "richss777/crumple-story-publish-session-677-1777298000",
    ]


def test_output_filter_is_forwarded_before_provider_download(monkeypatch, tmp_path):
    _install_dummy_kaggle(monkeypatch)
    module = importlib.import_module('video_announce.kaggle_client')
    calls = []
    class API:
        def kernels_output(self, kernel, **kwargs):
            calls.append(kwargs)
            return ['cherryflash_full_final.mp4'], None
    client = module.KaggleClient()
    monkeypatch.setattr(client, '_get_api', lambda: API())
    pattern = r'(?i)\.(?:mp4|webm|mov|json|log|txt)$'
    assert client.download_kernel_output('owner/kernel', path=tmp_path, file_pattern=pattern) == ['cherryflash_full_final.mp4']
    assert calls[0]['file_pattern'] == pattern
    assert calls[0]['page_size'] == 500
    client.download_kernel_output('owner/kernel', path=tmp_path)
    assert 'file_pattern' not in calls[1]
    assert calls[1]['page_size'] == 500


@pytest.mark.parametrize("method,api_method", [
    ("create_dataset", "dataset_create_new"),
    ("create_dataset_version", "dataset_create_version"),
])
@pytest.mark.parametrize("error", ["provider rejected creation", "slug already exists", None])
def test_dataset_creation_honors_sdk_error_response(monkeypatch, tmp_path, method, api_method, error):
    _install_dummy_kaggle(monkeypatch)
    module = importlib.import_module("video_announce.kaggle_client")
    client = module.KaggleClient()
    api = types.SimpleNamespace(**{
        api_method: lambda *args, **kwargs: types.SimpleNamespace(error=error)
    })
    monkeypatch.setattr(client, "_get_api", lambda: api)
    if error:
        with pytest.raises(RuntimeError, match=error):
            getattr(client, method)(tmp_path)
    else:
        getattr(client, method)(tmp_path)
