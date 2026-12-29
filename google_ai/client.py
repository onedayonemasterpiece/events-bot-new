"""Google AI client with Supabase-based rate limiting.

Features:
- Wrapper over google.genai with legacy google.generativeai fallback
- Atomic reserve/finalize through Supabase RPC
- NO_WAIT policy: raises RateLimitError immediately on limit exceeded
- Retries only on provider errors (max 3)
- Structured logging (JSON lines)
- Idempotency via request_uid
"""

from __future__ import annotations

import asyncio
import json
import logging
import math
import os
import random
import re
import time
import uuid
import urllib.error
import urllib.request
from dataclasses import dataclass, field
from datetime import datetime, timezone, timedelta
from typing import Any, Callable, NamedTuple, Optional, Sequence, TYPE_CHECKING
from time import monotonic as _monotonic

from google_ai.exceptions import RateLimitError, ProviderError, ReservationError
from google_ai.limiter_supabase import (
    GOOGLE_AI_LIMITER_SUPABASE_SERVICE_KEY_ENV,
    GOOGLE_AI_LIMITER_SUPABASE_URL_ENV,
)

if TYPE_CHECKING:
    from supabase import Client as SupabaseClient

logger = logging.getLogger(__name__)
IncidentNotifier = Callable[[str, dict[str, Any]], Any]

_DEFAULT_ENV_CANDIDATE_CACHE: dict[tuple[str, tuple[str, ...]], tuple[str, ...] | None] = {}
# Cache of active key ids for the emergency-overflow env names (keyed by the
# normalized alias tuple). Separate from the scoped default-env cache so the
# two lookups never clobber each other.
_OVERFLOW_ENV_CANDIDATE_CACHE: dict[tuple[str, ...], tuple[str, ...] | None] = {}
_NORMAL_POOL_ENV_CANDIDATE_CACHE: dict[tuple[str, ...], tuple[str, ...] | None] = {}
_NORMAL_POOL_CURSOR: dict[tuple[str, ...], int] = {}


def lite_text_model_chain(model: str, fallbacks: Sequence[str] = ()) -> list[str]:
    """Opt-in sibling routing for text consumers without provider tools."""
    siblings = {
        "gemini-3.1-flash-lite": "gemini-3.5-flash-lite",
        "gemini-3.5-flash-lite": "gemini-3.1-flash-lite",
    }
    chain: list[str] = []
    seen: set[str] = set()
    for candidate in (model, *fallbacks):
        normalized = candidate.strip().removeprefix("models/")
        for item in (normalized, siblings.get(normalized, "")):
            if item and item not in seen:
                seen.add(item)
                chain.append(item)
    return chain


def monitoring_text_model_chain(model: str, fallbacks: Sequence[str] = ()) -> list[str]:
    """Operator-enabled emergency route for the text-only event pipeline."""
    ordinary = lite_text_model_chain(model, fallbacks)
    reserves = [m.strip() for m in os.getenv("MONITORING_TEXT_RESERVE_MODELS", "").split(",") if m.strip()]
    allowed = {"gemini-2.5-flash", "gemini-3.6-flash"}
    if any(m not in allowed for m in reserves):
        raise ValueError("Unsupported MONITORING_TEXT_RESERVE_MODELS entry")
    primary = model.strip().removeprefix("models/")
    eligible = primary in allowed | {"gemini-3.1-flash-lite", "gemini-3.5-flash-lite"} or primary.startswith("gemma-")
    if not reserves or not eligible:
        return ordinary
    return list(dict.fromkeys([*reserves, *ordinary]))


def monitoring_text_primary(model: str) -> str:
    return monitoring_text_model_chain(model)[0]


def monitoring_attempt_cap() -> int | None:
    return 2 if os.getenv("MONITORING_TEXT_RESERVE_MODELS", "").strip() else None


@dataclass
class ReserveResult:
    """Result of a successful rate limit reservation."""
    ok: bool
    api_key_id: Optional[str] = None
    env_var_name: Optional[str] = None
    key_alias: Optional[str] = None
    minute_bucket: Optional[str] = None
    day_bucket: Optional[str] = None
    limits: Optional[dict] = None
    used_after: Optional[dict] = None
    blocked_reason: Optional[str] = None
    retry_after_ms: Optional[int] = None
    quota_scope: Optional[str] = None
    limiter_contract: Optional[str] = None
    bucket_strategy: Optional[str] = None


@dataclass
class UsageInfo:
    """Token usage information from provider response."""
    input_tokens: int = 0
    output_tokens: int = 0
    total_tokens: int = 0
    model: str = ""
    # New telemetry fields are appended after the original four positional
    # fields so legacy UsageInfo(input, output, total, model) stays compatible.
    thought_tokens: int = 0
    reserved_tokens: int = 0
    finish_reason: Optional[str] = None
    provider_response_id: Optional[str] = None
    provider_request_id: Optional[str] = None
    provider_model_version: Optional[str] = None
    input_count_source: str = "provider_usage"

    @property
    def actual_total_tokens(self) -> int:
        """Comparable actual usage without double-counting provider totals."""

        if self.total_tokens > 0:
            return int(self.total_tokens)
        return max(
            0,
            int(self.input_tokens) + int(self.output_tokens) + int(self.thought_tokens),
        )

    @property
    def reservation_actual_ratio(self) -> Optional[float]:
        """Reserved/actual ratio used by capacity calibration reports."""

        actual = self.actual_total_tokens
        if actual <= 0:
            return None
        return float(self.reserved_tokens) / float(actual)


class GenerateContentResult(NamedTuple):
    text: str
    usage: UsageInfo
    function_calls: tuple[dict[str, Any], ...] = ()
    candidate_content: Any = None

    def __repr__(self) -> str:
        return (
            f"GenerateContentResult(text={self.text!r}, usage={self.usage!r}, "
            f"function_calls={self.function_calls!r})"
        )


@dataclass(frozen=True)
class InputTokenCount:
    """Admission input count and whether it came from countTokens or fallback."""

    tokens: int
    source: str
    provider_model_name: Optional[str] = None
    fallback_error_type: Optional[str] = None


@dataclass(frozen=True)
class TokenReservationCalibration:
    """Persistable p99 completion reservation for one prompt family.

    ``output_ceiling_tokens`` remains a semantic generation ceiling.  This
    contract only changes the amount admitted against TPM, using observed
    output+thought usage plus an explicit safety margin.  A missing/empty
    calibration retains the conservative cold-start reservation.
    """

    model: str
    consumer: str
    prompt_version: str
    observed_p99_output_thought_tokens: int
    safety_margin_tokens: int
    sample_count: int

    @classmethod
    def from_observations(
        cls,
        *,
        model: str,
        consumer: str,
        prompt_version: str,
        output_thought_observations: Sequence[int],
        safety_margin_tokens: int,
    ) -> "TokenReservationCalibration":
        values = sorted(max(0, int(value)) for value in output_thought_observations)
        p99 = values[max(0, math.ceil(0.99 * len(values)) - 1)] if values else 0
        return cls(
            model=str(model),
            consumer=str(consumer),
            prompt_version=str(prompt_version),
            observed_p99_output_thought_tokens=p99,
            safety_margin_tokens=max(0, int(safety_margin_tokens)),
            sample_count=len(values),
        )

    def to_dict(self) -> dict[str, Any]:
        return {
            "model": self.model,
            "consumer": self.consumer,
            "prompt_version": self.prompt_version,
            "observed_p99_output_thought_tokens": self.observed_p99_output_thought_tokens,
            "safety_margin_tokens": self.safety_margin_tokens,
            "sample_count": self.sample_count,
        }

    @classmethod
    def from_dict(cls, value: dict[str, Any]) -> "TokenReservationCalibration":
        return cls(
            model=str(value["model"]),
            consumer=str(value["consumer"]),
            prompt_version=str(value["prompt_version"]),
            observed_p99_output_thought_tokens=max(
                0, int(value["observed_p99_output_thought_tokens"])
            ),
            safety_margin_tokens=max(0, int(value["safety_margin_tokens"])),
            sample_count=max(0, int(value["sample_count"])),
        )

    def completion_reservation(self, *, output_ceiling_tokens: int) -> int:
        ceiling = max(1, int(output_ceiling_tokens))
        if self.sample_count <= 0:
            return ceiling + GoogleAIClient.DEFAULT_TPM_RESERVE_EXTRA
        observed_with_margin = (
            self.observed_p99_output_thought_tokens + self.safety_margin_tokens
        )
        # Provider totals may include thought/tool overhead and a rolling tail
        # above p99.  A calibrated safety allowance may therefore exceed the
        # semantic generation ceiling.  Bound it by the old conservative
        # ceiling+extra rather than clipping the safety margin away.
        return max(
            1,
            min(
                ceiling + GoogleAIClient.DEFAULT_TPM_RESERVE_EXTRA,
                observed_with_margin,
            ),
        )


@dataclass
class RequestContext:
    """Context for a single request (may have multiple attempts)."""
    request_uid: str
    consumer: str
    account_name: Optional[str]
    model: str
    reserved_tpm: int
    requested_model: Optional[str] = None
    provider_model: Optional[str] = None
    provider_model_name: Optional[str] = None
    api_key_id: Optional[str] = None
    quota_scope: Optional[str] = None
    input_count_source: str = "heuristic_fallback"
    started_at: datetime = field(default_factory=lambda: datetime.now(timezone.utc))
    logical_request_uid: Optional[str] = None


@dataclass(frozen=True)
class ExternalCallLease:
    """Serializable identity for one strictly-accounted external provider POST.

    The lease deliberately stores the environment variable name rather than the
    secret.  Callers can pass it back to :class:`GoogleAIClient` to mark/finalize
    the request, while provider adapters resolve the key only immediately before
    the HTTP call.  One lease is valid for exactly one provider POST.
    """

    request_uid: str
    attempt_no: int
    consumer: str
    account_name: Optional[str]
    model: str
    reserved_tpm: int
    api_key_id: str
    env_var_name: str
    key_alias: Optional[str]
    minute_bucket: Optional[str]
    day_bucket: Optional[str]
    started_at: datetime

    def to_dict(self) -> dict[str, Any]:
        """JSON-safe checkpoint form; it never contains an API-key value."""

        return {
            "request_uid": self.request_uid,
            "attempt_no": self.attempt_no,
            "consumer": self.consumer,
            "account_name": self.account_name,
            "model": self.model,
            "reserved_tpm": self.reserved_tpm,
            "api_key_id": self.api_key_id,
            "env_var_name": self.env_var_name,
            "key_alias": self.key_alias,
            "minute_bucket": self.minute_bucket,
            "day_bucket": self.day_bucket,
            "started_at": self.started_at.astimezone(timezone.utc).isoformat(),
        }

    @classmethod
    def from_dict(cls, value: dict[str, Any]) -> "ExternalCallLease":
        """Restore a checkpointed lease without resolving its secret."""

        started_at = datetime.fromisoformat(str(value["started_at"]))
        if started_at.tzinfo is None:
            started_at = started_at.replace(tzinfo=timezone.utc)
        return cls(
            request_uid=str(value["request_uid"]),
            attempt_no=int(value["attempt_no"]),
            consumer=str(value["consumer"]),
            account_name=(
                str(value["account_name"])
                if value.get("account_name") is not None
                else None
            ),
            model=str(value["model"]),
            reserved_tpm=int(value["reserved_tpm"]),
            api_key_id=str(value["api_key_id"]),
            env_var_name=str(value["env_var_name"]),
            key_alias=(
                str(value["key_alias"])
                if value.get("key_alias") is not None
                else None
            ),
            minute_bucket=(
                str(value["minute_bucket"])
                if value.get("minute_bucket") is not None
                else None
            ),
            day_bucket=(
                str(value["day_bucket"])
                if value.get("day_bucket") is not None
                else None
            ),
            started_at=started_at,
        )


class GoogleAIClient:
    """Google AI client with rate limiting and retry logic.
    
    Usage:
        client = GoogleAIClient(
            supabase_client=get_supabase_client(),
            secrets_provider=get_provider(),
        )
        
        response = await client.generate_content_async(
            model="gemma-3-27b",
            prompt="Hello, world!",
        )
    """
    
    # Default values
    DEFAULT_MAX_OUTPUT_TOKENS = 8192
    DEFAULT_TPM_RESERVE_EXTRA = 1000
    DEFAULT_MULTIMODAL_IMAGE_TOKENS = 1600
    DEFAULT_EMBEDDING_TPM_RESERVE_EXTRA = 64
    # Heuristic budget for prompt token estimation. We intentionally overestimate
    # to avoid passing Supabase reserve checks and then hitting provider 429
    # on input-token-per-minute quotas.
    _BYTES_PER_TOKEN_ESTIMATE = 4.0
    MAX_RETRIES = 3
    RETRY_DELAYS_MS = [250, 500, 1000]  # Backoff delays
    RESERVE_FALLBACK_ENV = "GOOGLE_AI_ALLOW_RESERVE_FALLBACK"
    LOCAL_FALLBACK_ENV = "GOOGLE_AI_LOCAL_LIMITER_FALLBACK"
    LOCAL_FALLBACK_ON_ERROR_ENV = "GOOGLE_AI_LOCAL_LIMITER_ON_RESERVE_ERROR"
    LOCAL_RPM_ENV = "GOOGLE_AI_LOCAL_RPM"
    LOCAL_TPM_ENV = "GOOGLE_AI_LOCAL_TPM"
    LOCAL_RPD_ENV = "GOOGLE_AI_LOCAL_RPD"
    RESERVE_RPC_RECHECK_ENV = "GOOGLE_AI_RESERVE_RPC_RECHECK_SECONDS"
    RESERVE_RPC_RETRY_ATTEMPTS_ENV = "GOOGLE_AI_RESERVE_RPC_RETRY_ATTEMPTS"
    RESERVE_RPC_RETRY_BASE_DELAY_MS_ENV = "GOOGLE_AI_RESERVE_RPC_RETRY_BASE_DELAY_MS"
    INCIDENT_NOTIFICATIONS_ENV = "GOOGLE_AI_INCIDENT_NOTIFICATIONS"
    INCIDENT_COOLDOWN_ENV = "GOOGLE_AI_INCIDENT_COOLDOWN_SECONDS"
    TEXT_PRIMARY_MODEL = "gemma-3-27b"
    TEXT_MIN_GEMMA_B = 12
    # When Supabase client is configured with a non-public schema, PostgREST can
    # return 404 for RPC that exists in public. In that case we can retry via
    # direct REST call with explicit schema headers.
    RESERVE_DIRECT_RETRY_ENV = "GOOGLE_AI_RESERVE_DIRECT_RETRY"
    RESERVE_DIRECT_SCHEMA_ENV = "GOOGLE_AI_RESERVE_DIRECT_SCHEMA"
    RESERVE_SCOPE_TO_DEFAULT_ENV_ENV = "GOOGLE_AI_RESERVE_SCOPE_TO_DEFAULT_ENV"
    # Shared normal allocation for ordinary Google AI consumers. Rotation and
    # provider-side 429 failover belong to this gateway, not to feature code.
    # Explicit constructor pools remain available for genuinely scoped lanes.
    NORMAL_KEY_ENVS_ENV = "GOOGLE_AI_NORMAL_KEY_ENVS"
    # Comma-separated env names whose keys may be borrowed as emergency overflow
    # when the scoped lane is exhausted for the day. Empty = no overflow.
    RESERVE_OVERFLOW_KEY_ENVS_ENV = "GOOGLE_AI_RESERVE_OVERFLOW_KEY_ENVS"
    # A scoped reservation only spills into the overflow pool when it is blocked
    # for a *day-level* reason (the lane is out of daily budget) — never for a
    # per-minute spike (rpm/tpm), where waiting on the same key is correct.
    _RESERVE_OVERFLOW_TRIGGER_REASONS = frozenset({"rpd", "no_keys"})
    PROVIDER_TIMEOUT_ENV = "GOOGLE_AI_PROVIDER_TIMEOUT_SEC"
    # A successful reservation is safe for concurrent production clients only
    # when the database proves it aggregates and locks by Cloud project/model.
    # Older key/model-only RPCs omit this marker and are rejected fail-closed.
    REQUIRED_LIMITER_CONTRACT = "google_ai_project_model_atomic_v1"
    # The atomic v1 contract predates rolling-window/Pacific-day accounting.
    # Require the strategy marker as a second, fail-closed schema capability so
    # an old fixed-minute/UTC-day RPC cannot be accepted after this rollout.
    REQUIRED_BUCKET_STRATEGY = "rolling_60s_pacific_day_v2"
    EXTERNAL_ACCOUNTING_COMPAT_ENV = "GOOGLE_AI_EXTERNAL_ACCOUNTING_COMPAT"
    _EXTERNAL_TERMINAL_STATUSES = frozenset(
        {
            "requires_action",
            "completed",
            "failed",
            "cancelled",
            "incomplete",
            "budget_exceeded",
        }
    )
    _EXTERNAL_SEMANTIC_STATUSES = frozenset(
        {"not_evaluated", "passed", "failed"}
    )

    # Process-local limiter (used when Supabase reserve RPC is missing/flaky).
    _local_limiter_lock = asyncio.Lock()
    _local_limiter_minute_bucket: int | None = None
    _local_limiter_used_rpm: int = 0
    _local_limiter_used_tpm: int = 0
    _local_limiter_day_bucket: str | None = None
    _local_limiter_used_rpd: int = 0

    @staticmethod
    def _normalize_rate_limit_model(model: str) -> str:
        """Normalize model id used in Supabase RPC quota tables.

        Provider may use interactive Gemma variants (`-it`), while quota tables
        in some projects store base model ids (`gemma-3-27b`).
        """
        raw = (model or "").strip()
        if raw.startswith("models/"):
            raw = raw.split("/", 1)[1].strip()
        if raw.startswith("gemma-") and raw.endswith("-it"):
            return raw[:-3]
        return raw

    @classmethod
    def _gemma_b_size(cls, model: str) -> Optional[int]:
        normalized = cls._normalize_rate_limit_model(model).strip().lower()
        match = re.match(r"^gemma-\d+(?:\.\d+)?-(\d+)b$", normalized)
        if not match:
            return None
        try:
            return int(match.group(1))
        except Exception:
            return None

    @classmethod
    def _is_gemma_model(cls, model: str) -> bool:
        normalized = cls._normalize_rate_limit_model(model).strip().lower()
        return normalized.startswith("gemma-")

    @classmethod
    def _is_gemma4_model(cls, model: str) -> bool:
        normalized = cls._normalize_rate_limit_model(model).strip().lower()
        return normalized.startswith("gemma-4-")

    @classmethod
    def _is_disallowed_text_model(cls, model: str) -> bool:
        size = cls._gemma_b_size(model)
        return size is not None and size < cls.TEXT_MIN_GEMMA_B

    @staticmethod
    def _resolve_provider_model(model: str) -> tuple[str, str]:
        """Resolve model id passed to provider and fully-qualified model_name.

        Returns:
            Tuple of (provider_model, provider_model_name):
            - provider_model: short provider id (e.g. "gemma-3-27b-it")
            - provider_model_name: fully-qualified API id (e.g. "models/gemma-3-27b-it")
        """
        raw = (model or "").strip()
        if raw.startswith("models/"):
            provider_model = raw.split("/", 1)[1].strip() or raw
            return provider_model, raw

        provider_model = raw
        if provider_model.startswith("gemma-") and not provider_model.endswith("-it"):
            provider_model = f"{provider_model}-it"
        return provider_model, f"models/{provider_model}"
    
    def __init__(
        self,
        supabase_client: Optional["SupabaseClient"] = None,
        secrets_provider: Optional[Any] = None,
        consumer: str = "bot",
        account_name: Optional[str] = None,
        default_env_var_name: Optional[str] = None,
        dry_run: bool = False,
        incident_notifier: Optional[IncidentNotifier] = None,
        reserve_overflow_key_envs: Optional[Any] = None,
        reserve_key_envs: Optional[Any] = None,
    ):
        """Initialize the client.
        
        Args:
            supabase_client: Supabase client for rate limiting RPC calls
            secrets_provider: Provider for API keys (if None, uses env directly)
            consumer: Consumer identifier (bot/kaggle/script)
            account_name: Account name for logging (from GOOGLE_API_LOCALNAME)
            dry_run: If True, skip actual API calls (for testing)
        """
        self.supabase = supabase_client
        self.secrets_provider = secrets_provider
        self.consumer = consumer
        self.account_name = account_name or os.getenv("GOOGLE_API_LOCALNAME")
        self.default_env_var_name = (default_env_var_name or "GOOGLE_API_KEY").strip() or "GOOGLE_API_KEY"
        self.dry_run = dry_run
        self.allow_reserve_fallback = (
            os.getenv(self.RESERVE_FALLBACK_ENV, "0").strip().lower()
            in {"1", "true", "yes", "on"}
        )
        self.allow_local_limiter_fallback = (
            os.getenv(self.LOCAL_FALLBACK_ENV, "0").strip().lower()
            in {"1", "true", "yes", "on"}
        )
        self.allow_local_limiter_on_reserve_error = (
            os.getenv(self.LOCAL_FALLBACK_ON_ERROR_ENV, "0").strip().lower()
            in {"1", "true", "yes", "on"}
        )
        self.incident_notifier = incident_notifier
        self.incident_notifications_enabled = (
            os.getenv(self.INCIDENT_NOTIFICATIONS_ENV, "1").strip().lower()
            in {"1", "true", "yes", "on"}
        )
        self.incident_cooldown_seconds = self._read_int_env(
            self.INCIDENT_COOLDOWN_ENV,
            900,
        )
        self.reserve_rpc_recheck_seconds = self._read_int_env(
            self.RESERVE_RPC_RECHECK_ENV,
            60,
        )
        self.max_retries = self._read_int_env("GOOGLE_AI_MAX_RETRIES", self.MAX_RETRIES)
        # A declared normal pool normally rotates to another member after a
        # provider-side 429.  Consumers with a hard *physical send* budget may
        # disable that behavior explicitly; ordinary callers retain the
        # availability-oriented default.
        self.allow_provider_429_rotation = True
        # Model fallback after a provider request is availability-oriented by
        # default. Consumers with a strict physical-send budget can disable it
        # while still allowing a fallback when the limiter blocks before send.
        self.allow_provider_model_fallback = True
        # When true, the current google.genai SDK is mandatory and receives an
        # explicit one-attempt HTTP policy.  This is stronger than
        # ``max_retries=1``: the deprecated google.generativeai/GAPIC path can
        # retry transient HTTP failures underneath the application loop.
        self.hard_single_provider_attempt = False
        self.retry_delays_ms = self._read_retry_delays()
        self.fallback_models = self._read_fallback_models()
        self.provider_timeout_seconds = self._read_float_env(self.PROVIDER_TIMEOUT_ENV, 0.0)
        self.external_accounting_compat = (
            os.getenv(self.EXTERNAL_ACCOUNTING_COMPAT_ENV, "0").strip().lower()
            in {"1", "true", "yes", "on"}
        )
        self._incident_last_sent: dict[str, float] = {}
        self.scope_reserve_to_default_env = (
            os.getenv(self.RESERVE_SCOPE_TO_DEFAULT_ENV_ENV, "1").strip().lower()
            in {"1", "true", "yes", "on"}
        )
        # Emergency overflow: when the scoped lane is out of daily budget, these
        # extra env-named keys may be borrowed. Explicit constructor arg wins;
        # otherwise fall back to the global env (unset = disabled).
        self.reserve_overflow_key_envs = self._normalize_overflow_envs(
            reserve_overflow_key_envs
            if reserve_overflow_key_envs is not None
            else os.getenv(self.RESERVE_OVERFLOW_KEY_ENVS_ENV, "")
        )
        # A normal pool participates from the first reservation. It is owned by
        # the shared gateway rather than any one consumer: when no explicit
        # scoped override or explicit default lane is supplied, ordinary
        # clients inherit the same operator-configured allocation. Every
        # request starts at the next pool member and atomically probes only
        # eligible members through the RPC.
        self.reserve_key_envs = self._normalize_overflow_envs(
            reserve_key_envs
            if reserve_key_envs is not None
            else (
                os.getenv(self.NORMAL_KEY_ENVS_ENV, "")
                if default_env_var_name is None
                else ""
            )
        )

        # Cache missing Supabase RPCs to avoid noisy per-request fallbacks when
        # the Supabase project hasn't been migrated yet (PGRST202).
        self._reserve_rpc_missing = False
        self._reserve_rpc_missing_since = 0.0
        self._mark_sent_rpc_missing = False
        self._finalize_rpc_missing = False
        self._legacy_finalize_rpc_missing = False
        self._missing_rpc_logged: set[str] = set()
        
        # Lazy imports for Google provider SDKs. Prefer google.genai; keep the
        # legacy SDK only as a compatibility fallback while rollout finishes.
        self._genai_new = None
        self._genai = None

    @staticmethod
    def _read_int_env(name: str, default: int) -> int:
        raw = (os.getenv(name) or "").strip()
        if not raw:
            return default
        try:
            value = int(raw)
            return max(1, value)
        except Exception:
            return default

    @staticmethod
    def _read_float_env(name: str, default: float) -> float:
        raw = (os.getenv(name) or "").strip()
        if not raw:
            return default
        try:
            return max(0.0, float(raw))
        except Exception:
            return default

    def _read_retry_delays(self) -> list[int]:
        raw = (os.getenv("GOOGLE_AI_RETRY_DELAYS_MS") or "").strip()
        if not raw:
            return list(self.RETRY_DELAYS_MS)
        out: list[int] = []
        for part in raw.split(","):
            p = part.strip()
            if not p:
                continue
            try:
                out.append(max(50, int(p)))
            except Exception:
                continue
        return out or list(self.RETRY_DELAYS_MS)

    @staticmethod
    def _default_env_aliases(name: str | None) -> list[str]:
        raw = (name or "").strip()
        if not raw:
            return []
        names = [raw]
        match = re.match(r"^(GOOGLE_API_KEY)_?(\d+)$", raw)
        if match:
            prefix, suffix = match.groups()
            compact = f"{prefix}{suffix}"
            underscored = f"{prefix}_{suffix}"
            for alias in (compact, underscored):
                if alias not in names:
                    names.append(alias)
        return names

    def _resolve_default_env_candidate_key_ids(
        self,
        *,
        consumer: str,
    ) -> list[str] | None:
        if self.supabase is None or not self.scope_reserve_to_default_env:
            return None
        env_names = tuple(self._default_env_aliases(self.default_env_var_name))
        if not env_names:
            return None
        cache_key = (consumer, env_names)
        if cache_key in _DEFAULT_ENV_CANDIDATE_CACHE:
            cached = _DEFAULT_ENV_CANDIDATE_CACHE[cache_key]
            if cached is None:
                return None
            return list(cached)
        try:
            result = (
                self.supabase.table("google_ai_api_keys")
                .select("id, env_var_name, priority")
                .eq("is_active", True)
                .in_("env_var_name", list(env_names))
                .order("priority")
                .order("id")
                .execute()
            )
            rows = list(result.data or [])
        except Exception as exc:
            logger.error(
                "google_ai.default_env_candidates_failed consumer=%s env=%s err=%s",
                consumer,
                ",".join(env_names),
                exc,
            )
            raise ReservationError(
                "Google AI key metadata lookup failed for the explicitly scoped lane"
            ) from exc
        ids = tuple(
            str(row.get("id"))
            for row in rows
            if row.get("id") and str(row.get("env_var_name") or "") in env_names
        )
        if not ids:
            logger.warning(
                "google_ai.default_env_candidates_missing consumer=%s env=%s",
                consumer,
                ",".join(env_names),
            )
            _DEFAULT_ENV_CANDIDATE_CACHE[cache_key] = ()
            return []
        _DEFAULT_ENV_CANDIDATE_CACHE[cache_key] = ids
        return list(ids)

    @staticmethod
    def _normalize_overflow_envs(value: Any) -> list[str]:
        """Parse the overflow-key-env configuration (CSV string or list)."""
        if value is None:
            return []
        raw_items = value.split(",") if isinstance(value, str) else list(value)
        out: list[str] = []
        seen: set[str] = set()
        for item in raw_items:
            name = str(item or "").strip()
            if not name or name in seen:
                continue
            seen.add(name)
            out.append(name)
        return out

    def _resolve_overflow_candidate_key_ids(
        self,
        *,
        exclude: list[str] | None,
    ) -> list[str] | None:
        """Active key ids for the configured overflow env names, minus ``exclude``.

        Returns the ids ordered by ``priority`` so the RPC borrows the
        cheapest-priority spare key first. None when overflow is unconfigured,
        unavailable, or fully covered by the scoped pool.
        """
        if self.supabase is None or not self.reserve_overflow_key_envs:
            return None
        env_names: list[str] = []
        seen: set[str] = set()
        for raw in self.reserve_overflow_key_envs:
            for alias in self._default_env_aliases(raw):
                if alias not in seen:
                    seen.add(alias)
                    env_names.append(alias)
        env_tuple = tuple(env_names)
        if not env_tuple:
            return None
        if env_tuple in _OVERFLOW_ENV_CANDIDATE_CACHE:
            ids = _OVERFLOW_ENV_CANDIDATE_CACHE[env_tuple]
        else:
            try:
                result = (
                    self.supabase.table("google_ai_api_keys")
                    .select("id, env_var_name, priority")
                    .eq("is_active", True)
                    .in_("env_var_name", list(env_tuple))
                    .order("priority")
                    .order("id")
                    .execute()
                )
                rows = list(result.data or [])
                ids = tuple(
                    str(row.get("id"))
                    for row in rows
                    if row.get("id") and str(row.get("env_var_name") or "") in env_tuple
                )
            except Exception as exc:
                logger.warning(
                    "google_ai.overflow_candidates_failed envs=%s err=%s",
                    ",".join(env_tuple),
                    exc,
                )
                ids = None
            _OVERFLOW_ENV_CANDIDATE_CACHE[env_tuple] = ids
        if not ids:
            return None
        exclude_set = set(exclude or [])
        out = [key_id for key_id in ids if key_id not in exclude_set]
        return out or None

    def _resolve_normal_pool_candidate_key_ids(self) -> list[str] | None:
        """Resolve the explicitly configured normal key pool.

        Missing registry members never widen the request to all active keys.
        A completely unresolved pool is represented as ``[]`` so strict
        consumers can fail closed instead of silently using the default lane.
        """

        if self.supabase is None or not self.reserve_key_envs:
            return None
        env_names: list[str] = []
        seen: set[str] = set()
        for raw in self.reserve_key_envs:
            for alias in self._default_env_aliases(raw):
                if alias not in seen:
                    seen.add(alias)
                    env_names.append(alias)
        env_tuple = tuple(env_names)
        if not env_tuple:
            return []
        if env_tuple in _NORMAL_POOL_ENV_CANDIDATE_CACHE:
            cached = _NORMAL_POOL_ENV_CANDIDATE_CACHE[env_tuple]
            return [] if cached == () else (list(cached) if cached else None)
        try:
            result = (
                self.supabase.table("google_ai_api_keys")
                .select("id, env_var_name, priority")
                .eq("is_active", True)
                .in_("env_var_name", list(env_tuple))
                .order("priority")
                .order("id")
                .execute()
            )
            rows = list(result.data or [])
            by_env = {
                str(row.get("env_var_name") or ""): str(row.get("id"))
                for row in rows
                if row.get("id")
            }
            # Preserve operator pool order, including compact/underscored aliases.
            ids: list[str] = []
            for configured in self.reserve_key_envs:
                for alias in self._default_env_aliases(configured):
                    key_id = by_env.get(alias)
                    if key_id and key_id not in ids:
                        ids.append(key_id)
                        break
            missing = [
                name
                for name in self.reserve_key_envs
                if not any(alias in by_env for alias in self._default_env_aliases(name))
            ]
            if missing:
                logger.warning(
                    "google_ai.normal_pool_members_missing consumer=%s envs=%s",
                    self.consumer,
                    ",".join(missing),
                )
                # This is a declared normal allocation, not a best-effort
                # fallback list. A partial pool would hide registry drift and
                # defeat the promised rotation/capacity contract.
                _NORMAL_POOL_ENV_CANDIDATE_CACHE[env_tuple] = ()
                return []
            cached_ids: tuple[str, ...] = tuple(ids)
            _NORMAL_POOL_ENV_CANDIDATE_CACHE[env_tuple] = cached_ids
            return list(cached_ids)
        except Exception as exc:
            logger.error(
                "google_ai.normal_pool_candidates_failed consumer=%s envs=%s err=%s",
                self.consumer,
                ",".join(env_tuple),
                exc,
            )
            raise ReservationError(
                "Google AI key metadata lookup failed for the normal pool"
            ) from exc

    def _candidate_quota_scopes(self, key_ids: list[str]) -> dict[str, str]:
        """Resolve key -> provider quota scope without ever widening on error."""

        if self.supabase is None or not key_ids:
            return {}
        try:
            result = (
                self.supabase.table("google_ai_api_keys")
                .select("id, quota_scope")
                .eq("is_active", True)
                .in_("id", key_ids)
                .execute()
            )
            rows = list(result.data or [])
        except Exception as exc:
            logger.error(
                "google_ai.quota_scope_metadata_failed consumer=%s err=%s",
                self.consumer,
                exc,
            )
            return {}
        scopes = {
            str(row.get("id")): str(row.get("quota_scope") or "").strip()
            for row in rows
            if row.get("id") and str(row.get("quota_scope") or "").strip()
        }
        if any(key_id not in scopes for key_id in key_ids):
            logger.error(
                "google_ai.quota_scope_metadata_incomplete consumer=%s requested=%s resolved=%s",
                self.consumer,
                len(key_ids),
                len(scopes),
            )
            return {}
        return scopes

    def _provider_429_rotation_candidates(
        self,
        *,
        explicit_candidate_key_ids: Optional[list[str]],
        exclude_key_ids: set[str],
        exclude_quota_scopes: set[str],
    ) -> list[str]:
        """Return unused members of an explicitly configured normal pool.

        Provider-side quota can drift from the shared reservation ledger when
        another process/project consumer uses the same Google key.  Only a
        declared normal pool may absorb that drift: emergency overflow remains
        fail-fast, and an explicit caller scope is never widened.
        """

        if not self.reserve_key_envs:
            return []
        pool = self._resolve_normal_pool_candidate_key_ids() or []
        if explicit_candidate_key_ids is not None:
            allowed = set(explicit_candidate_key_ids)
            pool = [key_id for key_id in pool if key_id in allowed]
        pool = [key_id for key_id in pool if key_id not in exclude_key_ids]
        scopes = self._candidate_quota_scopes(pool)
        if not scopes:
            return []
        return [
            key_id
            for key_id in pool
            if scopes[key_id] not in exclude_quota_scopes
        ]

    async def _report_provider_429(
        self,
        *,
        ctx: RequestContext,
        attempt_no: int,
        retry_after_ms: int | None,
    ) -> bool:
        """Publish provider-side quota drift to the shared ledger.

        Rotation is unsafe if this report fails: another process could select
        the same Cloud-project scope immediately.  Callers therefore rotate
        only after this RPC succeeds.
        """

        if self.supabase is None:
            return False
        try:
            await self._call_supabase_rpc_with_retries(
                "google_ai_report_provider_429",
                {
                    "p_request_uid": ctx.request_uid,
                    "p_attempt_no": attempt_no,
                    "p_retry_after_ms": retry_after_ms,
                },
                log_label="provider_429",
            )
            return True
        except Exception as exc:
            logger.error(
                "google_ai.provider_429_report_failed consumer=%s model=%s scope=%s err=%s",
                ctx.consumer,
                ctx.model,
                ctx.quota_scope,
                exc,
            )
            return False

    @staticmethod
    def _rotated_normal_pool(candidate_key_ids: list[str]) -> list[str]:
        if not candidate_key_ids:
            return []
        pool_key = tuple(candidate_key_ids)
        cursor = int(_NORMAL_POOL_CURSOR.get(pool_key, 0)) % len(candidate_key_ids)
        _NORMAL_POOL_CURSOR[pool_key] = (cursor + 1) % len(candidate_key_ids)
        return candidate_key_ids[cursor:] + candidate_key_ids[:cursor]

    @classmethod
    def _reserve_result_from_data(cls, data: dict[str, Any]) -> "ReserveResult":
        limiter_contract = str(data.get("limiter_contract") or "").strip() or None
        bucket_strategy = str(data.get("bucket_strategy") or "").strip() or None
        quota_scope = str(data.get("quota_scope") or "").strip() or None
        raw_ok = bool(data.get("ok", False))
        ok = raw_ok
        blocked_reason = data.get("blocked_reason")
        if ok and limiter_contract != cls.REQUIRED_LIMITER_CONTRACT:
            blocked_reason = (
                "limiter_contract_missing"
                if limiter_contract is None
                else "limiter_contract_incompatible"
            )
            logger.critical(
                "google_ai.reserve_contract_rejected required=%s received=%s",
                cls.REQUIRED_LIMITER_CONTRACT,
                limiter_contract or "<missing>",
            )
            ok = False
        elif ok and bucket_strategy != cls.REQUIRED_BUCKET_STRATEGY:
            blocked_reason = (
                "limiter_bucket_strategy_missing"
                if bucket_strategy is None
                else "limiter_bucket_strategy_incompatible"
            )
            logger.critical(
                "google_ai.reserve_bucket_strategy_rejected required=%s received=%s",
                cls.REQUIRED_BUCKET_STRATEGY,
                bucket_strategy or "<missing>",
            )
            ok = False
        elif ok and quota_scope is None:
            blocked_reason = "limiter_quota_scope_missing"
            logger.critical(
                "google_ai.reserve_quota_scope_rejected contract=%s",
                limiter_contract,
            )
            ok = False
        expose_key_metadata = ok or not raw_ok
        return ReserveResult(
            ok=ok,
            # Never expose usable key metadata from an unverified successful
            # response.  This prevents callers from accidentally bypassing the
            # gate by inspecting fields while ``ok`` is false.
            api_key_id=data.get("api_key_id") if expose_key_metadata else None,
            env_var_name=data.get("env_var_name") if expose_key_metadata else None,
            key_alias=data.get("key_alias") if expose_key_metadata else None,
            minute_bucket=data.get("minute_bucket"),
            day_bucket=data.get("day_bucket"),
            limits=data.get("limits"),
            used_after=data.get("used_after"),
            blocked_reason=blocked_reason,
            retry_after_ms=data.get("retry_after_ms"),
            quota_scope=quota_scope,
            limiter_contract=limiter_contract,
            bucket_strategy=bucket_strategy,
        )

    async def _run_reserve_rpc(self, payload: dict[str, Any]) -> dict[str, Any]:
        """Call ``google_ai_reserve`` with short transient retries; return parsed row."""
        retry_attempts = self._read_int_env(self.RESERVE_RPC_RETRY_ATTEMPTS_ENV, 2)
        retry_attempts = max(1, min(retry_attempts, 6))
        retry_base_delay_ms = self._read_int_env(self.RESERVE_RPC_RETRY_BASE_DELAY_MS_ENV, 350)
        retry_base_delay_ms = max(50, min(retry_base_delay_ms, 5000))
        rpc_error: Exception | None = None
        result = None
        for rpc_attempt in range(1, retry_attempts + 1):
            try:
                result = self.supabase.rpc("google_ai_reserve", payload).execute()
                rpc_error = None
                break
            except Exception as exc:
                rpc_error = exc
                transient = self._is_transient_reserve_rpc_error(exc)
                if not transient or rpc_attempt >= retry_attempts:
                    raise
                delay_ms = int(retry_base_delay_ms * (2 ** (rpc_attempt - 1)))
                delay_ms += random.randint(0, max(30, retry_base_delay_ms // 2))
                delay_ms = min(delay_ms, 7000)
                logger.warning(
                    "google_ai.reserve_rpc_transient_retry attempt=%s/%s delay_ms=%s err=%s",
                    rpc_attempt,
                    retry_attempts,
                    delay_ms,
                    str(exc)[:260],
                )
                await asyncio.sleep(delay_ms / 1000.0)
        if result is None:
            if rpc_error:
                raise rpc_error
            raise RuntimeError("google_ai_reserve returned no result")
        data = result.data
        if isinstance(data, list) and data:
            data = data[0]
        return data

    async def _call_supabase_rpc_with_retries(
        self,
        fn_name: str,
        payload: dict[str, Any],
        *,
        log_label: str,
    ) -> Any:
        """Call a Supabase RPC with short retries on transient transport errors."""
        retry_attempts = self._read_int_env(self.RESERVE_RPC_RETRY_ATTEMPTS_ENV, 2)
        retry_attempts = max(1, min(retry_attempts, 6))
        retry_base_delay_ms = self._read_int_env(
            self.RESERVE_RPC_RETRY_BASE_DELAY_MS_ENV,
            350,
        )
        retry_base_delay_ms = max(50, min(retry_base_delay_ms, 5000))
        last_exc: Exception | None = None
        for rpc_attempt in range(1, retry_attempts + 1):
            try:
                return self.supabase.rpc(fn_name, payload).execute()
            except Exception as exc:
                last_exc = exc
                transient = self._is_transient_reserve_rpc_error(exc)
                if not transient or rpc_attempt >= retry_attempts:
                    raise
                delay_ms = int(retry_base_delay_ms * (2 ** (rpc_attempt - 1)))
                delay_ms += random.randint(0, max(30, retry_base_delay_ms // 2))
                delay_ms = min(delay_ms, 7000)
                logger.warning(
                    "google_ai.%s_rpc_transient_retry fn=%s attempt=%s/%s delay_ms=%s err=%s",
                    log_label,
                    fn_name,
                    rpc_attempt,
                    retry_attempts,
                    delay_ms,
                    exc,
                )
                await asyncio.sleep(delay_ms / 1000.0)
        raise last_exc or RuntimeError(f"RPC failed: {fn_name}")

    @staticmethod
    def _is_transient_reserve_rpc_error(exc: Exception) -> bool:
        cls_name = exc.__class__.__name__.lower()
        msg = str(exc or "").lower()
        if "timeout" in cls_name or "ssl" in cls_name or "connection" in cls_name:
            return True
        markers = (
            "timed out",
            "timeout",
            "handshake",
            "server disconnected",
            "connection reset",
            "connection aborted",
            "eof",
            "unexpected eof",
            "temporarily unavailable",
            "tls",
            "ssl",
        )
        return any(token in msg for token in markers)

    def _read_fallback_models(self) -> list[str]:
        raw = (os.getenv("GOOGLE_AI_FALLBACK_MODELS") or "").strip()
        if not raw:
            return []
        out: list[str] = []
        seen: set[str] = set()
        for part in raw.split(","):
            model = part.strip()
            if not model:
                continue
            key = model.lower()
            if key in seen:
                continue
            seen.add(key)
            out.append(model)
        return out

    def _build_model_chain(
        self,
        requested_model: str,
        fallback_models: Optional[list[str]] = None,
    ) -> list[str]:
        requested = (requested_model or "").strip()
        effective_fallbacks = (
            self.fallback_models if fallback_models is None else fallback_models
        )
        chain: list[str] = []
        seen: set[str] = set()
        for model in [requested, *effective_fallbacks]:
            m = (model or "").strip()
            if not m:
                continue
            if self._is_disallowed_text_model(m):
                logger.warning(
                    "google_ai.model_chain_skip model=%s reason=below_%sb_text_policy",
                    m,
                    self.TEXT_MIN_GEMMA_B,
                )
                continue
            key = self._normalize_rate_limit_model(m).lower()
            if key in seen:
                continue
            seen.add(key)
            chain.append(m)
        has_gemma = self._is_gemma_model(requested) or any(
            self._is_gemma_model(m) for m in effective_fallbacks
        )
        return chain or [self.TEXT_PRIMARY_MODEL if has_gemma else requested_model]

    async def _notify_incident(
        self,
        kind: str,
        *,
        ctx: RequestContext | None = None,
        severity: str = "critical",
        message: str | None = None,
        details: dict[str, Any] | None = None,
    ) -> None:
        if not self.incident_notifier or not self.incident_notifications_enabled:
            return

        model = (ctx.requested_model if ctx else None) or (ctx.model if ctx else None) or ""
        base = f"{kind}:{self.consumer}:{model}"
        dedupe_key = base
        if details:
            code = details.get("error_code") or details.get("blocked_reason") or details.get("error_type")
            if code:
                dedupe_key = f"{base}:{code}"

        now = _monotonic()
        last = self._incident_last_sent.get(dedupe_key)
        if last is not None and (now - last) < float(self.incident_cooldown_seconds):
            return
        self._incident_last_sent[dedupe_key] = now

        payload: dict[str, Any] = {
            "kind": kind,
            "severity": severity,
            "consumer": self.consumer,
            "account_name": self.account_name,
            "message": message,
            "ts": datetime.now(timezone.utc).isoformat(),
        }
        if ctx:
            payload.update(
                {
                    "request_uid": ctx.request_uid,
                    "logical_request_uid": ctx.logical_request_uid or ctx.request_uid,
                    "model": ctx.model,
                    "requested_model": ctx.requested_model or ctx.model,
                    "provider_model": ctx.provider_model,
                    "provider_model_name": ctx.provider_model_name,
                    "invoked_model": ctx.provider_model_name or ctx.requested_model or ctx.model,
                }
            )
        if details:
            payload.update(details)
        try:
            maybe = self.incident_notifier(kind, payload)
            if asyncio.iscoroutine(maybe):
                await maybe
        except Exception as exc:
            logger.warning("google_ai incident notifier failed: %s", exc)
    
    @property
    def genai(self):
        """Lazy-load legacy google.generativeai module."""
        if self._genai is None:
            try:
                import google.generativeai as genai
                self._genai = genai
            except ImportError:
                raise ImportError(
                    "google-generativeai package not installed. "
                    "Install with: pip install google-generativeai"
                )
        return self._genai

    @property
    def genai_new(self):
        """Lazy-load the current google.genai SDK."""
        if self._genai_new is None:
            try:
                from google import genai

                self._genai_new = genai
            except ImportError:
                return None
        return self._genai_new

    def _strict_external_candidate_key_ids(
        self,
        key_envs: Sequence[str],
    ) -> list[str]:
        """Resolve an explicit env-name pool without widening or fallback.

        This path is intentionally independent of the permissive GenerateContent
        compatibility fallbacks.  Managed-agent calls are expensive and must
        fail closed when the shared ledger or any declared pool member is absent.
        """

        normalized = self._normalize_overflow_envs(key_envs)
        if not normalized:
            raise ReservationError("external call requires a non-empty key_env pool")
        if self.supabase is None:
            raise ReservationError("external call requires the shared Supabase limiter")

        aliases: list[str] = []
        for configured in normalized:
            for alias in self._default_env_aliases(configured):
                if alias not in aliases:
                    aliases.append(alias)
        try:
            result = (
                self.supabase.table("google_ai_api_keys")
                .select("id, env_var_name, priority")
                .eq("is_active", True)
                .in_("env_var_name", aliases)
                .order("priority")
                .order("id")
                .execute()
            )
            rows = list(result.data or [])
        except Exception as exc:
            raise ReservationError(
                f"failed to resolve external key pool: {str(exc)[:300]}"
            ) from exc

        by_env = {
            str(row.get("env_var_name") or ""): str(row.get("id"))
            for row in rows
            if row.get("id")
        }
        ids: list[str] = []
        missing: list[str] = []
        for configured in normalized:
            selected = next(
                (
                    by_env[alias]
                    for alias in self._default_env_aliases(configured)
                    if alias in by_env
                ),
                None,
            )
            if not selected:
                missing.append(configured)
            elif selected not in ids:
                ids.append(selected)
        if missing or len(ids) != len(normalized):
            # Env names are metadata and safe to report; key values are never read
            # on this failure path.
            suffix = f": {','.join(missing)}" if missing else ""
            raise ReservationError(f"external key pool is incomplete{suffix}")
        return ids

    async def reserve_external_call(
        self,
        *,
        model: str,
        reserved_tpm: int,
        key_envs: Sequence[str],
        request_uid: Optional[str] = None,
    ) -> ExternalCallLease:
        """Reserve one provider POST against an explicit, fail-closed key pool.

        No process-local limiter, default key, emergency overflow, or direct REST
        RPC fallback is permitted.  A fresh UUID is generated unless the caller
        supplies one for crash-safe idempotent replay.
        """

        limit_model = self._normalize_rate_limit_model(model)
        if not limit_model:
            raise ValueError("model is required")
        try:
            reserved = int(reserved_tpm)
        except (TypeError, ValueError) as exc:
            raise ValueError("reserved_tpm must be an integer") from exc
        if reserved < 1:
            raise ValueError("reserved_tpm must be positive")

        uid = request_uid or str(uuid.uuid4())
        try:
            uid = str(uuid.UUID(uid))
        except (TypeError, ValueError, AttributeError) as exc:
            raise ValueError("request_uid must be a UUID") from exc

        candidate_ids = self._strict_external_candidate_key_ids(key_envs)
        ctx = RequestContext(
            request_uid=uid,
            consumer=self.consumer,
            account_name=self.account_name,
            model=limit_model,
            requested_model=limit_model,
            provider_model=limit_model,
            provider_model_name=limit_model,
            reserved_tpm=reserved,
        )
        last_result = ReserveResult(ok=False, blocked_reason="no_keys")
        payload_base = {
            "p_request_uid": uid,
            "p_attempt_no": 1,
            "p_consumer": ctx.consumer,
            "p_account_name": ctx.account_name,
            "p_model": ctx.model,
            "p_reserved_tpm": ctx.reserved_tpm,
        }
        try:
            for key_id in self._rotated_normal_pool(candidate_ids):
                data = await self._run_reserve_rpc(
                    {**payload_base, "p_candidate_key_ids": [key_id]}
                )
                last_result = self._reserve_result_from_data(data)
                if last_result.ok:
                    break
                if (last_result.blocked_reason or "").lower() not in {
                    "rpm",
                    "tpm",
                    "rpd",
                    "no_keys",
                }:
                    break
        except Exception as exc:
            raise ReservationError(
                f"strict external reservation failed: {str(exc)[:300]}"
            ) from exc

        if not last_result.ok:
            if (last_result.blocked_reason or "").startswith(
                ("limiter_contract_", "limiter_bucket_strategy_")
            ):
                raise ReservationError(
                    "external reservation requires limiter contract/strategy "
                    f"{self.REQUIRED_LIMITER_CONTRACT}/"
                    f"{self.REQUIRED_BUCKET_STRATEGY}; received "
                    f"{last_result.limiter_contract or '<missing>'}/"
                    f"{last_result.bucket_strategy or '<missing>'}"
                )
            raise RateLimitError(
                blocked_reason=last_result.blocked_reason or "unknown",
                retry_after_ms=last_result.retry_after_ms,
                model=ctx.model,
                api_key_id=last_result.api_key_id,
                minute_bucket=last_result.minute_bucket,
                day_bucket=last_result.day_bucket,
                quota_scope=last_result.quota_scope,
                quota_reason=last_result.blocked_reason or "unknown",
            )
        if not last_result.api_key_id or not last_result.env_var_name:
            raise ReservationError("external reservation returned incomplete key metadata")

        return ExternalCallLease(
            request_uid=uid,
            attempt_no=1,
            consumer=ctx.consumer,
            account_name=ctx.account_name,
            model=ctx.model,
            reserved_tpm=ctx.reserved_tpm,
            api_key_id=str(last_result.api_key_id),
            env_var_name=str(last_result.env_var_name),
            key_alias=last_result.key_alias,
            minute_bucket=last_result.minute_bucket,
            day_bucket=last_result.day_bucket,
            started_at=ctx.started_at,
        )

    def get_external_call_api_key(self, lease: ExternalCallLease) -> str:
        """Resolve a leased key at call time without logging or storing it."""

        api_key = self._get_api_key(lease.env_var_name)
        if not api_key:
            raise ReservationError(
                f"API key not found for leased env: {lease.env_var_name}"
            )
        return api_key

    async def mark_external_call_sent(self, lease: ExternalCallLease) -> None:
        """Public sent marker for adapters that own their HTTP transport."""

        if self.supabase is None:
            raise ReservationError("external call requires the shared Supabase limiter")
        try:
            await self._call_supabase_rpc_with_retries(
                "google_ai_mark_sent",
                {
                    "p_request_uid": lease.request_uid,
                    "p_attempt_no": lease.attempt_no,
                },
                log_label="external_mark_sent",
            )
        except Exception as exc:
            raise ReservationError(
                f"external mark_sent failed: {str(exc)[:300]}"
            ) from exc

    async def finalize_external_call(
        self,
        lease: ExternalCallLease,
        *,
        provider_interaction_id: Optional[str],
        provider_terminal_status: str,
        usage: Optional[UsageInfo],
        duration_ms: int,
        semantic_status: str = "not_evaluated",
        error: Optional[ProviderError] = None,
    ) -> None:
        """Finalize provider accounting without claiming semantic success.

        ``completed`` is only a provider terminal state.  The independent
        ``semantic_status`` remains ``not_evaluated`` until a downstream
        validator records its verdict with :meth:`record_external_call_semantic_result`.
        """

        terminal = (provider_terminal_status or "").strip().lower()
        semantic = (semantic_status or "").strip().lower()
        if terminal not in self._EXTERNAL_TERMINAL_STATUSES:
            raise ValueError(f"not a terminal external status: {terminal or '<empty>'}")
        if semantic not in self._EXTERNAL_SEMANTIC_STATUSES:
            raise ValueError(f"invalid semantic status: {semantic or '<empty>'}")
        if semantic == "passed" and terminal != "completed":
            raise ValueError("semantic pass requires provider completed status")
        if self.supabase is None:
            raise ReservationError("external call requires the shared Supabase limiter")

        payload = {
            "p_request_uid": lease.request_uid,
            "p_attempt_no": lease.attempt_no,
            "p_provider_interaction_id": provider_interaction_id,
            "p_provider_terminal_status": terminal,
            "p_semantic_status": semantic,
            "p_usage_input_tokens": usage.input_tokens if usage else None,
            "p_usage_output_tokens": usage.output_tokens if usage else None,
            "p_usage_total_tokens": usage.total_tokens if usage else None,
            "p_duration_ms": max(0, int(duration_ms)),
            "p_error_type": error.error_type if error else None,
            "p_error_code": error.error_code if error else None,
            "p_error_message": error.error_message if error else None,
        }
        try:
            await self._call_supabase_rpc_with_retries(
                "google_ai_finalize_interaction",
                payload,
                log_label="external_finalize",
            )
        except Exception as exc:
            if self.external_accounting_compat and self._is_missing_rpc_error(
                exc, "google_ai_finalize_interaction"
            ):
                # Temporary canary/debug bridge for an older shared ledger. It
                # still reconciles token usage and request terminality, while
                # semantic truth remains in FestivalWebResearchLaneRun. The
                # strict production default is fail-closed until migration 007.
                await self._call_supabase_rpc_with_retries(
                    "google_ai_finalize",
                    {
                        "p_request_uid": lease.request_uid,
                        "p_attempt_no": lease.attempt_no,
                        "p_usage_input_tokens": usage.input_tokens if usage else None,
                        "p_usage_output_tokens": usage.output_tokens if usage else None,
                        "p_usage_total_tokens": usage.total_tokens if usage else None,
                        "p_duration_ms": max(0, int(duration_ms)),
                        "p_provider_status": "succeeded" if terminal == "completed" else "failed",
                        "p_error_type": error.error_type if error else None,
                        "p_error_code": error.error_code if error else None,
                        "p_error_message": error.error_message if error else None,
                    },
                    log_label="external_finalize_compat",
                )
                logger.warning(
                    "External interaction used compatibility accounting; apply migration 007 before production"
                )
                return
            raise ReservationError(
                f"external interaction finalize failed: {str(exc)[:300]}"
            ) from exc

    async def record_external_call_semantic_result(
        self,
        lease: ExternalCallLease,
        *,
        semantic_status: str,
        semantic_error: Optional[str] = None,
    ) -> None:
        """Record the downstream semantic validator's independent verdict."""

        semantic = (semantic_status or "").strip().lower()
        if semantic not in {"passed", "failed"}:
            raise ValueError("semantic_status must be passed or failed")
        if self.supabase is None:
            raise ReservationError("external call requires the shared Supabase limiter")
        try:
            await self._call_supabase_rpc_with_retries(
                "google_ai_record_interaction_semantic",
                {
                    "p_request_uid": lease.request_uid,
                    "p_attempt_no": lease.attempt_no,
                    "p_semantic_status": semantic,
                    "p_semantic_error": (
                        str(semantic_error)[:1000] if semantic_error else None
                    ),
                },
                log_label="external_semantic",
            )
        except Exception as exc:
            if self.external_accounting_compat and self._is_missing_rpc_error(
                exc, "google_ai_record_interaction_semantic"
            ):
                logger.warning(
                    "External semantic verdict retained only in operational DB; migration 007 is missing"
                )
                return
            raise ReservationError(
                f"external semantic result failed: {str(exc)[:300]}"
            ) from exc
    
    async def generate_content_async(
        self,
        model: str,
        prompt: Any,
        generation_config: Optional[dict] = None,
        safety_settings: Optional[list] = None,
        max_output_tokens: Optional[int] = None,
        candidate_key_ids: Optional[list[str]] = None,
        fallback_models: Optional[list[str]] = None,
        *,
        allow_model_fallback: bool = True,
        provider_timeout_seconds: Optional[float] = None,
        max_provider_attempts: Optional[int] = None,
        attempt_observer: Optional[Callable[[dict[str, Any]], None]] = None,
        use_provider_count_tokens: bool = False,
        input_token_count: Optional[InputTokenCount] = None,
        reservation_calibration: Optional[TokenReservationCalibration] = None,
        prompt_version: Optional[str] = None,
    ) -> tuple[str, UsageInfo]:
        """Keep the original text-only tuple contract."""
        result = await self._generate_content_result_async(**{k: v for k, v in locals().items() if k != "self"})
        return result.text, result.usage

    async def generate_content_structured_async(
        self, model: str, prompt: Any, **kwargs: Any
    ) -> GenerateContentResult:
        """Return ordered provider function calls without executing them."""
        return await self._generate_content_result_async(
            model=model, prompt=prompt, capture_function_calls=True, **kwargs
        )

    async def _generate_content_result_async(
        self,
        model: str,
        prompt: Any,
        generation_config: Optional[dict] = None,
        safety_settings: Optional[list] = None,
        max_output_tokens: Optional[int] = None,
        candidate_key_ids: Optional[list[str]] = None,
        fallback_models: Optional[list[str]] = None,
        *,
        allow_model_fallback: bool = True,
        provider_timeout_seconds: Optional[float] = None,
        max_provider_attempts: Optional[int] = None,
        attempt_observer: Optional[Callable[[dict[str, Any]], None]] = None,
        use_provider_count_tokens: bool = False,
        input_token_count: Optional[InputTokenCount] = None,
        reservation_calibration: Optional[TokenReservationCalibration] = None,
        prompt_version: Optional[str] = None,
        capture_function_calls: bool = False,
    ) -> GenerateContentResult:
        """Generate content with rate limiting and retries.
        
        Args:
            model: Model name (e.g., "gemma-3-27b")
            prompt: Input prompt or multimodal content parts
            generation_config: Optional generation config
            safety_settings: Optional safety settings
            max_output_tokens: Max output tokens (for TPM reservation)
            candidate_key_ids: Optional list of API key IDs to try
            fallback_models: Optional per-call model fallback chain.
            allow_model_fallback: Per-call opt-out from every model fallback.
                The shared limiter and project-scoped key allocation still apply.
            provider_timeout_seconds: Positive per-call cap; a stricter configured
                provider timeout still applies. Does not mutate this shared client.
            max_provider_attempts: Optional ceiling on physical sends across
                retries, key rotation and model fallback for this logical call.
            attempt_observer: Optional synchronous hook called after the shared
                limiter marks an attempt sent and before the provider request.
                Only non-secret model/attempt metadata is exposed.
            use_provider_count_tokens: Use Google's input-only ``countTokens``
                endpoint before admission. Any counting failure safely falls
                back to the conservative local estimate.
            input_token_count: Optional previously counted input, allowing a
                caller to persist/reuse exact counting evidence.
            reservation_calibration: Optional persisted p99 output+thought
                contract for this exact model/consumer/prompt version.
            prompt_version: Prompt-family version used to bind calibration.
            
        Returns:
            GenerateContentResult with visible text, UsageInfo and optional function calls.
            
        Raises:
            RateLimitError: If rate limits exceeded (NO_WAIT)
            ProviderError: If provider error after max retries
        """
        requested_model = (model or "").strip()
        if input_token_count is None and use_provider_count_tokens:
            input_token_count = await self.count_input_tokens_async(
                model=requested_model,
                prompt=prompt,
            )
        request_uid = str(uuid.uuid4())
        model_chain = self._build_model_chain(requested_model, fallback_models)
        if not allow_model_fallback:
            model_chain = [requested_model]
        provider_attempt_cap = (
            max(1, int(max_provider_attempts))
            if max_provider_attempts is not None
            else None
        )
        attempt_cursor = 0
        quota_admission_blocks = 0

        last_error: Optional[Exception] = None
        for model_index, model_name in enumerate(model_chain):
            limit_model = self._normalize_rate_limit_model(model_name)
            # countTokens is model-specific. Reuse its exact value only for the
            # requested model; a fallback model returns to conservative input
            # estimation unless the caller invokes it separately.
            model_input_count = input_token_count if model_index == 0 else None
            reserved_tpm = self._calculate_reserved_tpm(
                prompt=prompt,
                max_output_tokens=max_output_tokens or self.DEFAULT_MAX_OUTPUT_TOKENS,
                input_token_count=model_input_count,
                calibration=reservation_calibration,
                model=limit_model,
                prompt_version=prompt_version,
            )
            provider_model, provider_model_name = self._resolve_provider_model(
                model_name or limit_model
            )
            ctx = RequestContext(
                # The ledger's request.model is immutable. Reusing its UID for
                # another model charges/finalizes the original model's bucket.
                request_uid=request_uid if model_index == 0 else str(uuid.uuid4()),
                logical_request_uid=request_uid,
                consumer=self.consumer,
                account_name=self.account_name,
                model=limit_model,
                requested_model=model_name or limit_model,
                provider_model=provider_model,
                provider_model_name=provider_model_name,
                reserved_tpm=reserved_tpm,
                input_count_source=(
                    model_input_count.source
                    if model_input_count is not None
                    else "heuristic_fallback"
                ),
            )

            local_attempt_no = 0
            provider_429_excluded_key_ids: set[str] = set()
            provider_429_excluded_quota_scopes: set[str] = set()
            attempt_candidate_key_ids = candidate_key_ids
            while True:
                local_attempt_no += 1
                attempt_cursor += 1
                attempt_no = attempt_cursor
                try:
                    function_calls: list[dict[str, Any]] | None = [] if capture_function_calls else None
                    candidate_content: list[Any] | None = [] if capture_function_calls else None
                    response_text, usage = await self._attempt_generate(
                        ctx=ctx,
                        attempt_no=attempt_no,
                        prompt=prompt,
                        generation_config=generation_config,
                        safety_settings=safety_settings,
                        max_output_tokens=max_output_tokens,
                        candidate_key_ids=attempt_candidate_key_ids,
                        attempt_observer=attempt_observer,
                        provider_timeout_seconds=provider_timeout_seconds,
                        **({"function_calls_out": function_calls} if function_calls is not None else {}),
                        **({"candidate_content_out": candidate_content} if candidate_content is not None else {}),
                    )
                    usage.model = limit_model
                    return GenerateContentResult(
                        response_text, usage, tuple(function_calls or ()),
                        candidate_content[0] if candidate_content else None,
                    )
                except RateLimitError as e:
                    if not e.quota_scope:
                        e.quota_scope = ctx.quota_scope
                    if not e.quota_reason:
                        e.quota_reason = e.blocked_reason
                    blocked_reason = (e.blocked_reason or "").strip().lower()
                    if blocked_reason in {"rpm", "tpm", "rpd"}:
                        # Local quota admission denied the request before a provider
                        # send. Keep the cap for physical sends, but let an unused
                        # model in the fallback chain try its own quota pool.
                        quota_admission_blocks += 1
                    has_quota_fallback = (
                        allow_model_fallback
                        and
                        blocked_reason in {"rpm", "tpm", "rpd", "provider_429"}
                        and model_index < (len(model_chain) - 1)
                        and (
                            provider_attempt_cap is None
                            or attempt_cursor - quota_admission_blocks < provider_attempt_cap
                        )
                    )
                    if has_quota_fallback:
                        last_error = e
                        next_model = model_chain[model_index + 1]
                        self._log_event(
                            "google_ai.model_quota_fallback",
                            ctx,
                            attempt_no=attempt_no,
                            blocked_reason=blocked_reason,
                            retry_after_ms=e.retry_after_ms,
                            next_model=next_model,
                        )
                        await self._notify_incident(
                            "rate_limit_model_fallback",
                            ctx=ctx,
                            severity="warning",
                            message=str(e),
                            details={
                                "blocked_reason": blocked_reason,
                                "retry_after_ms": e.retry_after_ms,
                                "next_model": next_model,
                            },
                        )
                        break
                    if blocked_reason in {"no_keys", "model_not_found"}:
                        await self._notify_incident(
                            "rate_limit_blocked",
                            ctx=ctx,
                            severity="critical",
                            message=str(e),
                            details={
                                "blocked_reason": e.blocked_reason,
                                "retry_after_ms": e.retry_after_ms,
                            },
                        )
                    raise
                except ReservationError as e:
                    last_error = e
                    await self._notify_incident(
                        "reservation_error",
                        ctx=ctx,
                        severity="critical",
                        message=str(e),
                    )
                    raise
                except ProviderError as e:
                    last_error = e
                    if not e.quota_scope:
                        e.quota_scope = ctx.quota_scope
                    if not e.model:
                        e.model = ctx.model
                    if int(getattr(e, "status_code", 0) or 0) == 429:
                        if not self.allow_provider_429_rotation:
                            raise
                        selected_key_id = (ctx.api_key_id or "").strip()
                        selected_quota_scope = (ctx.quota_scope or "").strip()
                        report_ok = await self._report_provider_429(
                            ctx=ctx,
                            attempt_no=attempt_no,
                            retry_after_ms=e.retry_after_ms,
                        )
                        if not report_ok:
                            raise
                        selected_key_was_already_excluded = (
                            selected_key_id in provider_429_excluded_key_ids
                        )
                        if selected_key_id:
                            provider_429_excluded_key_ids.add(selected_key_id)
                        if selected_quota_scope:
                            provider_429_excluded_quota_scopes.add(selected_quota_scope)
                        remaining_key_ids = self._provider_429_rotation_candidates(
                            explicit_candidate_key_ids=candidate_key_ids,
                            exclude_key_ids=provider_429_excluded_key_ids,
                            exclude_quota_scopes=provider_429_excluded_quota_scopes,
                        )
                        if (
                            selected_key_id
                            and not selected_key_was_already_excluded
                            and remaining_key_ids
                            and (
                                provider_attempt_cap is None
                                or attempt_cursor - quota_admission_blocks < provider_attempt_cap
                            )
                        ):
                            self._log_event(
                                "google_ai.provider_key_rotation",
                                ctx,
                                attempt_no=attempt_no,
                                exhausted_api_key_id=selected_key_id,
                                exhausted_quota_scope=selected_quota_scope,
                                remaining_pool_members=len(remaining_key_ids),
                                retry_after_ms=e.retry_after_ms,
                            )
                            attempt_candidate_key_ids = remaining_key_ids
                            continue
                        # Unpooled consumers and exhausted/explicitly scoped
                        # pools never send again into the same provider quota
                        # scope.  A configured model fallback may use its own
                        # independent model quota; otherwise remain fail-fast.
                        has_fallback = (
                            allow_model_fallback
                            and
                            self.allow_provider_model_fallback
                            and model_index < (len(model_chain) - 1)
                            and (
                                provider_attempt_cap is None
                                or attempt_cursor - quota_admission_blocks < provider_attempt_cap
                            )
                        )
                        if has_fallback:
                            next_model = model_chain[model_index + 1]
                            self._log_event(
                                "google_ai.model_fallback",
                                ctx,
                                attempt_no=attempt_no,
                                next_model=next_model,
                                error=e,
                            )
                            await self._notify_incident(
                                "provider_error_fallback",
                                ctx=ctx,
                                severity="warning",
                                message=str(e),
                                details={
                                    "error_type": e.error_type,
                                    "status_code": e.status_code,
                                    "attempt_no": attempt_no,
                                    "next_model": next_model,
                                    "exhausted_quota_scope": selected_quota_scope,
                                },
                            )
                            break
                        raise
                    can_retry = (
                        bool(e.retryable)
                        and local_attempt_no < self.max_retries
                        and (
                            provider_attempt_cap is None
                                or attempt_cursor - quota_admission_blocks < provider_attempt_cap
                        )
                    )
                    if can_retry:
                        delay_ms = self.retry_delays_ms[
                            min(local_attempt_no - 1, len(self.retry_delays_ms) - 1)
                        ]
                        if e.retry_after_ms:
                            delay_ms = max(int(delay_ms), int(e.retry_after_ms))
                        jitter_ms = random.randint(0, 100)
                        await asyncio.sleep((delay_ms + jitter_ms) / 1000)
                        self._log_event("google_ai.retry", ctx, attempt_no=attempt_no, error=str(e))
                        continue

                    has_fallback = (
                        allow_model_fallback
                        and
                        self.allow_provider_model_fallback
                        and model_index < (len(model_chain) - 1)
                        and (
                            provider_attempt_cap is None
                            or attempt_cursor - quota_admission_blocks < provider_attempt_cap
                        )
                    )
                    await self._notify_incident(
                        "provider_error_fallback" if has_fallback else "provider_error",
                        ctx=ctx,
                        severity="warning" if has_fallback else "critical",
                        message=str(e),
                        details={
                            "error_type": e.error_type,
                            "error_code": e.error_code,
                            "status_code": e.status_code,
                            "retryable": int(bool(e.retryable)),
                            "attempt_no": attempt_no,
                            "max_retries": self.max_retries,
                            "next_model": model_chain[model_index + 1] if has_fallback else None,
                        },
                    )
                    if has_fallback:
                        self._log_event(
                            "google_ai.model_fallback",
                            ctx,
                            attempt_no=attempt_no,
                            next_model=model_chain[model_index + 1],
                            error=e,
                        )
                        break
                    raise

        raise last_error or ProviderError(error_type="unknown", error_message="Max retries exceeded")
    

    async def embed_content_async(
        self,
        model: str,
        text: str,
        *,
        output_dimensionality: int = 768,
        task_type: Optional[str] = None,
        title: Optional[str] = None,
        candidate_key_ids: Optional[list[str]] = None,
    ) -> tuple[tuple[float, ...], UsageInfo]:
        """Generate a text embedding through the same reserve/finalize limiter.

        Embedding provider calls must not bypass ``google_ai_reserve``.  The
        Google embedding REST response does not currently expose token usage in
        the shape we use here, so finalize records a conservative reserved-token
        estimate as best-effort usage and does not reduce the reserved TPM.
        """

        request_uid = str(uuid.uuid4())
        model_name = (model or "").strip()
        limit_model = self._normalize_rate_limit_model(model_name)
        provider_model, provider_model_name = self._resolve_provider_model(model_name or limit_model)
        reserved_tpm = self._calculate_reserved_embedding_tpm(text)
        ctx = RequestContext(
            request_uid=request_uid,
            consumer=self.consumer,
            account_name=self.account_name,
            model=limit_model,
            requested_model=model_name or limit_model,
            provider_model=provider_model,
            provider_model_name=provider_model_name,
            reserved_tpm=reserved_tpm,
        )

        last_error: Optional[Exception] = None
        for attempt_no in range(1, self.max_retries + 1):
            try:
                return await self._attempt_embed(
                    ctx=ctx,
                    attempt_no=attempt_no,
                    text=text,
                    output_dimensionality=output_dimensionality,
                    task_type=task_type,
                    title=title,
                    candidate_key_ids=candidate_key_ids,
                )
            except RateLimitError:
                raise
            except ReservationError:
                raise
            except ProviderError as exc:
                last_error = exc
                if int(getattr(exc, "status_code", 0) or 0) == 429:
                    raise
                can_retry = bool(exc.retryable) and attempt_no < self.max_retries
                if can_retry:
                    delay_ms = self.retry_delays_ms[min(attempt_no - 1, len(self.retry_delays_ms) - 1)]
                    if exc.retry_after_ms:
                        delay_ms = max(int(delay_ms), int(exc.retry_after_ms))
                    await asyncio.sleep((delay_ms + random.randint(0, 100)) / 1000)
                    self._log_event("google_ai.embedding_retry", ctx, attempt_no=attempt_no, error=str(exc))
                    continue
                raise
        raise last_error or ProviderError(error_type="unknown", error_message="Max embedding retries exceeded")

    async def _attempt_embed(
        self,
        *,
        ctx: RequestContext,
        attempt_no: int,
        text: str,
        output_dimensionality: int,
        task_type: Optional[str],
        title: Optional[str],
        candidate_key_ids: Optional[list[str]],
    ) -> tuple[tuple[float, ...], UsageInfo]:
        reserve_result = await self._reserve(ctx, attempt_no, candidate_key_ids)
        if not reserve_result.ok:
            raise RateLimitError(
                blocked_reason=reserve_result.blocked_reason or "unknown",
                retry_after_ms=reserve_result.retry_after_ms,
                model=ctx.model,
                api_key_id=reserve_result.api_key_id,
                minute_bucket=reserve_result.minute_bucket,
                day_bucket=reserve_result.day_bucket,
                quota_scope=reserve_result.quota_scope,
                quota_reason=reserve_result.blocked_reason or "unknown",
            )

        ctx.api_key_id = reserve_result.api_key_id
        ctx.quota_scope = reserve_result.quota_scope
        self._log_event("google_ai.reserve_ok", ctx, attempt_no=attempt_no, reserve=reserve_result)

        api_key = self._get_api_key(reserve_result.env_var_name)
        if not api_key:
            await self._notify_incident(
                "missing_api_key",
                ctx=ctx,
                severity="critical",
                message=f"API key not found: {reserve_result.env_var_name}",
                details={"env_var_name": reserve_result.env_var_name},
            )
            raise ReservationError(f"API key not found: {reserve_result.env_var_name}")

        await self._mark_sent(ctx, attempt_no)
        start_time = _monotonic()
        try:
            if self.dry_run:
                values = tuple(0.0 for _ in range(max(1, int(output_dimensionality))))
            else:
                values = await self._call_embedding_provider(
                    api_key=api_key,
                    model=ctx.requested_model or ctx.model,
                    text=text,
                    output_dimensionality=output_dimensionality,
                    task_type=task_type,
                    title=title,
                )
            duration_ms = int((_monotonic() - start_time) * 1000)
        except Exception as exc:
            duration_ms = int((_monotonic() - start_time) * 1000)
            provider_error = self._classify_error(exc)
            await self._finalize(ctx=ctx, attempt_no=attempt_no, usage=None, duration_ms=duration_ms, error=provider_error)
            self._log_event("google_ai.embedding_call_error", ctx, attempt_no=attempt_no, duration_ms=duration_ms, error=provider_error)
            raise provider_error

        usage = UsageInfo(input_tokens=int(ctx.reserved_tpm or 0), output_tokens=0, total_tokens=int(ctx.reserved_tpm or 0))
        await self._finalize(ctx=ctx, attempt_no=attempt_no, usage=usage, duration_ms=duration_ms)
        self._log_event("google_ai.embedding_call_ok", ctx, attempt_no=attempt_no, duration_ms=duration_ms, usage=usage)
        return values, usage

    async def _call_embedding_provider(
        self,
        *,
        api_key: str,
        model: str,
        text: str,
        output_dimensionality: int,
        task_type: Optional[str],
        title: Optional[str],
    ) -> tuple[float, ...]:
        def _sync_call() -> tuple[float, ...]:
            provider_model, provider_model_name = self._resolve_provider_model(model)
            endpoint = f"https://generativelanguage.googleapis.com/v1beta/{provider_model_name}:embedContent"
            payload: dict[str, Any] = {
                "model": provider_model_name,
                "content": {"parts": [{"text": text}]},
                "outputDimensionality": int(output_dimensionality),
            }
            if task_type:
                payload["taskType"] = str(task_type)
            if title:
                payload["title"] = str(title)
            request = urllib.request.Request(
                endpoint,
                data=json.dumps(payload, ensure_ascii=False).encode("utf-8"),
                method="POST",
                headers={"Content-Type": "application/json", "x-goog-api-key": api_key},
            )
            timeout_sec = float(self.provider_timeout_seconds or 0.0) or None
            with urllib.request.urlopen(request, timeout=timeout_sec) as response:
                response_payload = json.loads(response.read().decode("utf-8") or "{}")
            values = response_payload.get("embedding", {}).get("values")
            if not isinstance(values, list) or len(values) != int(output_dimensionality):
                got = len(values) if isinstance(values, list) else "missing"
                raise RuntimeError(f"Gemini embedding returned unexpected dimension: {got}")
            return tuple(float(value) for value in values)

        return await asyncio.to_thread(_sync_call)

    async def _attempt_generate(
        self,
        ctx: RequestContext,
        attempt_no: int,
        prompt: Any,
        generation_config: Optional[dict],
        safety_settings: Optional[list],
        max_output_tokens: Optional[int],
        candidate_key_ids: Optional[list[str]],
        attempt_observer: Optional[Callable[[dict[str, Any]], None]] = None,
        provider_timeout_seconds: Optional[float] = None,
        function_calls_out: Optional[list[dict[str, Any]]] = None,
        candidate_content_out: Optional[list[Any]] = None,
    ) -> tuple[str, UsageInfo]:
        """Single attempt to generate content."""
        
        # 1. Reserve rate limit slot
        reserve_result = await self._reserve(ctx, attempt_no, candidate_key_ids)
        
        if not reserve_result.ok:
            raise RateLimitError(
                blocked_reason=reserve_result.blocked_reason or "unknown",
                retry_after_ms=reserve_result.retry_after_ms,
                model=ctx.model,
                api_key_id=reserve_result.api_key_id,
                minute_bucket=reserve_result.minute_bucket,
                day_bucket=reserve_result.day_bucket,
                quota_scope=reserve_result.quota_scope,
                quota_reason=reserve_result.blocked_reason or "unknown",
            )

        ctx.api_key_id = reserve_result.api_key_id
        ctx.quota_scope = reserve_result.quota_scope
        self._log_event("google_ai.reserve_ok", ctx, attempt_no=attempt_no, reserve=reserve_result)
        
        # 2. Get API key
        api_key = self._get_api_key(reserve_result.env_var_name)
        if not api_key:
            await self._notify_incident(
                "missing_api_key",
                ctx=ctx,
                severity="critical",
                message=f"API key not found: {reserve_result.env_var_name}",
                details={"env_var_name": reserve_result.env_var_name},
            )
            raise ReservationError(f"API key not found: {reserve_result.env_var_name}")
        
        # 3. Mark as sent (before actual call)
        await self._mark_sent(ctx, attempt_no)
        if attempt_observer is not None:
            try:
                attempt_observer(
                    {
                        "attempt_no": attempt_no,
                        "requested_model": ctx.requested_model or ctx.model,
                        "provider_model": ctx.provider_model,
                        "provider_model_name": ctx.provider_model_name,
                    }
                )
            except Exception:
                logger.warning("google_ai attempt_observer failed", exc_info=True)
        
        # 4. Call provider
        start_time = _monotonic()
        try:
            if self.dry_run:
                # Dry run mode for testing
                prompt_preview = self._prompt_text_for_estimate(prompt)[:50]
                response_text = f"[DRY RUN] Response for: {prompt_preview}..."
                usage = UsageInfo(
                    input_tokens=100,
                    output_tokens=50,
                    total_tokens=150,
                    finish_reason="STOP",
                )
            else:
                response_text, usage = await self._call_provider(
                    api_key=api_key,
                    model=ctx.requested_model or ctx.model,
                    prompt=prompt,
                    generation_config=generation_config,
                    safety_settings=safety_settings,
                    max_output_tokens=max_output_tokens,
                    provider_timeout_seconds=provider_timeout_seconds,
                    **({"function_calls_out": function_calls_out} if function_calls_out is not None else {}),
                    **({"candidate_content_out": candidate_content_out} if candidate_content_out is not None else {}),
                )
            
            duration_ms = int((_monotonic() - start_time) * 1000)
            
        except asyncio.CancelledError:
            duration_ms = int((_monotonic() - start_time) * 1000)
            cancelled_error = ProviderError(
                error_type="cancelled",
                error_message="Provider call cancelled after shared reservation was sent",
                retryable=False,
            )
            # asyncio cancellation derives from BaseException, so the ordinary
            # provider-error branch below does not run. Finalize explicitly and
            # shield the accounting RPC: sent attempts must not remain
            # indefinitely ambiguous when an outer stage wall clock expires.
            try:
                await asyncio.shield(
                    self._finalize(
                        ctx=ctx,
                        attempt_no=attempt_no,
                        usage=None,
                        duration_ms=duration_ms,
                        error=cancelled_error,
                    )
                )
            except Exception as finalize_error:
                logger.warning(
                    "Failed to finalize cancelled Google AI attempt: %s",
                    finalize_error,
                )
            self._log_event(
                "google_ai.call_cancelled",
                ctx,
                attempt_no=attempt_no,
                duration_ms=duration_ms,
                error=cancelled_error,
            )
            raise
        except Exception as e:
            duration_ms = int((_monotonic() - start_time) * 1000)
            
            # Classify error
            provider_error = self._classify_error(e)
            
            if not provider_error.quota_scope:
                provider_error.quota_scope = ctx.quota_scope
            if not provider_error.model:
                provider_error.model = ctx.model
            error_usage = (
                provider_error.usage
                if isinstance(provider_error.usage, UsageInfo)
                else None
            )
            if error_usage is not None:
                error_usage.reserved_tokens = int(ctx.reserved_tpm)
                error_usage.input_count_source = ctx.input_count_source

            # Finalize with all accounting evidence returned by the provider,
            # even when its finish reason makes the semantic response unusable.
            await self._finalize(
                ctx=ctx,
                attempt_no=attempt_no,
                usage=error_usage,
                duration_ms=duration_ms,
                error=provider_error,
            )
            
            self._log_event(
                "google_ai.call_error",
                ctx,
                attempt_no=attempt_no,
                duration_ms=duration_ms,
                error=provider_error,
            )
            
            raise provider_error
        
        usage.reserved_tokens = int(ctx.reserved_tpm)
        usage.input_count_source = ctx.input_count_source

        # 5. Finalize (update usage, reconcile TPM)
        await self._finalize(
            ctx=ctx,
            attempt_no=attempt_no,
            usage=usage,
            duration_ms=duration_ms,
        )
        
        self._log_event(
            "google_ai.call_ok",
            ctx,
            attempt_no=attempt_no,
            duration_ms=duration_ms,
            usage=usage,
        )
        
        return response_text, usage
    
    async def _reserve(
        self,
        ctx: RequestContext,
        attempt_no: int,
        candidate_key_ids: Optional[list[str]],
    ) -> ReserveResult:
        """Reserve rate limit slot via Supabase RPC."""
        # Model-specific project routing requires the shared registry and ledger.
        # A direct local key cannot preserve this scope, even during RPC outages.
        allow_local_fallback = self.allow_local_limiter_fallback and not os.getenv(
            "GOOGLE_AI_MODEL_KEY_ENVS_JSON", ""
        ).strip()
        if not self.supabase:
            if self.reserve_key_envs:
                logger.error(
                    "google_ai.normal_pool_limiter_unavailable consumer=%s envs=%s",
                    ctx.consumer,
                    ",".join(self.reserve_key_envs),
                )
                return ReserveResult(
                    ok=False,
                    blocked_reason="normal_pool_limiter_unavailable",
                )
            # No Supabase still must not become an unlimited production bypass:
            # use the same process-local fail-fast limiter as the RPC-missing
            # fallback unless a local caller explicitly disables it.
            logger.warning("No Supabase client, using local rate limit reservation")
            if allow_local_fallback:
                return await self._local_reserve(
                    ctx,
                    attempt_no=attempt_no,
                    key_alias="local-fallback-no-supabase",
                    blocked_reason="supabase_unavailable",
                )
            return ReserveResult(ok=False, blocked_reason="shared_limiter_unavailable")
        was_cached_missing = self._reserve_rpc_missing
        if was_cached_missing:
            now = _monotonic()
            age = (
                now - self._reserve_rpc_missing_since
                if self._reserve_rpc_missing_since > 0
                else 0.0
            )
            if age < self.reserve_rpc_recheck_seconds:
                if allow_local_fallback:
                    return await self._local_reserve(
                        ctx,
                        attempt_no=attempt_no,
                        key_alias="local-fallback-no-rpc-cached",
                        blocked_reason="reserve_rpc_missing",
                    )
                return ReserveResult(ok=False, blocked_reason="reserve_rpc_missing")
            # Cooldown elapsed: retry RPC once instead of staying in cached fallback forever.
            self._reserve_rpc_missing = False
            logger.warning(
                "google_ai.reserve_rpc_recheck consumer=%s model=%s age_s=%.1f",
                ctx.consumer,
                ctx.model,
                age,
            )

        if self._reserve_rpc_missing:
            if allow_local_fallback:
                return await self._local_reserve(
                    ctx,
                    attempt_no=attempt_no,
                    key_alias="local-fallback-no-rpc-cached",
                    blocked_reason="reserve_rpc_missing",
                )
            return ReserveResult(ok=False, blocked_reason="reserve_rpc_missing")
        
        caller_candidate_scope_explicit = candidate_key_ids is not None
        scoped_candidate_key_ids = candidate_key_ids
        normal_pool_active = scoped_candidate_key_ids is None and bool(self.reserve_key_envs)
        if normal_pool_active:
            scoped_candidate_key_ids = self._resolve_normal_pool_candidate_key_ids()
            if not scoped_candidate_key_ids:
                return ReserveResult(
                    ok=False,
                    blocked_reason="normal_pool_candidates_missing",
                )
        elif scoped_candidate_key_ids is None:
            scoped_candidate_key_ids = self._resolve_default_env_candidate_key_ids(
                consumer=ctx.consumer,
            )
        # Model access can differ by Cloud project (e.g. legacy 2.5 access).
        # Intersect the configured model pool with the caller's existing scope;
        # never widen credentials, enable local accounting or borrow overflow.
        raw_model_pools = os.getenv("GOOGLE_AI_MODEL_KEY_ENVS_JSON", "").strip()
        if raw_model_pools:
            try:
                pools = json.loads(raw_model_pools)
                if not isinstance(pools, dict):
                    raise ValueError("model pools must be an object")
                envs = pools.get(ctx.model)
                if envs is not None:
                    if not isinstance(envs, list) or not envs or not all(isinstance(e, str) and e.strip() for e in envs):
                        raise ValueError("model pool must contain environment names")
                    rows = self.supabase.table("google_ai_api_keys").select("id").eq("is_active", True).in_("env_var_name", envs).execute().data or []
                    allowed_ids = {str(row["id"]) for row in rows}
                    scoped_candidate_key_ids = [key for key in (scoped_candidate_key_ids or []) if key in allowed_ids]
                    caller_candidate_scope_explicit = True
                    if not scoped_candidate_key_ids:
                        return ReserveResult(ok=False, blocked_reason="model_pool_no_keys")
                    self._log_event("google_ai.model_pool_selected", ctx, candidates=len(scoped_candidate_key_ids))
            except Exception as exc:
                logger.warning("google_ai.model_pool_invalid model=%s error_type=%s", ctx.model, type(exc).__name__)
                return ReserveResult(ok=False, blocked_reason="model_pool_invalid")
        if scoped_candidate_key_ids == []:
            logger.warning(
                "google_ai.reserve_default_env_candidates_missing_fallback "
                "consumer=%s env=%s",
                ctx.consumer,
                self.default_env_var_name,
            )
            if allow_local_fallback:
                return await self._local_reserve(
                    ctx,
                    attempt_no=attempt_no,
                    key_alias="local-fallback-default-env-missing",
                    blocked_reason="default_env_candidates_missing",
                )
            return ReserveResult(ok=False, blocked_reason="default_env_candidates_missing")

        payload = {
            "p_request_uid": ctx.request_uid,
            "p_attempt_no": attempt_no,
            "p_consumer": ctx.consumer,
            "p_account_name": ctx.account_name,
            "p_model": ctx.model,
            "p_reserved_tpm": ctx.reserved_tpm,
            "p_candidate_key_ids": scoped_candidate_key_ids,
        }

        try:
            if normal_pool_active and isinstance(scoped_candidate_key_ids, list):
                last_result = ReserveResult(ok=False, blocked_reason="no_keys")
                for key_id in self._rotated_normal_pool(scoped_candidate_key_ids):
                    pool_payload = dict(payload)
                    pool_payload["p_candidate_key_ids"] = [key_id]
                    pool_data = await self._run_reserve_rpc(pool_payload)
                    pool_result = self._reserve_result_from_data(pool_data)
                    last_result = pool_result
                    if pool_result.ok:
                        self._log_event(
                            "google_ai.reserve_normal_pool_used",
                            ctx,
                            attempt_no=attempt_no,
                            reserve=pool_result,
                        )
                        return pool_result
                    if (pool_result.blocked_reason or "").strip().lower() not in {
                        "rpm",
                        "tpm",
                        "rpd",
                        "no_keys",
                    }:
                        return pool_result
                return last_result

            data = await self._run_reserve_rpc(payload)
            result = self._reserve_result_from_data(data)

            if result.ok:
                if was_cached_missing:
                    logger.info(
                        "google_ai.reserve_rpc_recovered consumer=%s model=%s",
                        ctx.consumer,
                        ctx.model,
                    )
                    self._reserve_rpc_missing_since = 0.0
                    self._missing_rpc_logged.discard("google_ai_reserve")
                return result

            # Scoped lane refused. If it is out of *daily* budget (rpd/no_keys)
            # and an emergency overflow pool is configured, retry the reservation
            # once with the scoped + spare keys merged. The RPC orders by priority
            # and skips the exhausted scoped key, so it borrows the cheapest spare
            # key only when the lane is genuinely out of daily budget. The same
            # request_uid/attempt_no is safe to reuse: a blocked reservation never
            # writes a request_attempts row, so there is no idempotency conflict.
            blocked = (result.blocked_reason or "").strip().lower()
            if (
                not caller_candidate_scope_explicit
                and isinstance(scoped_candidate_key_ids, list)
                and scoped_candidate_key_ids
                and blocked in self._RESERVE_OVERFLOW_TRIGGER_REASONS
            ):
                overflow_ids = self._resolve_overflow_candidate_key_ids(
                    exclude=scoped_candidate_key_ids
                )
                if overflow_ids:
                    payload["p_candidate_key_ids"] = list(scoped_candidate_key_ids) + overflow_ids
                    overflow_data = await self._run_reserve_rpc(payload)
                    overflow_result = self._reserve_result_from_data(overflow_data)
                    if overflow_result.ok:
                        if was_cached_missing:
                            self._reserve_rpc_missing_since = 0.0
                            self._missing_rpc_logged.discard("google_ai_reserve")
                        self._log_event(
                            "google_ai.reserve_overflow_used",
                            ctx,
                            attempt_no=attempt_no,
                            reserve=overflow_result,
                        )
                        return overflow_result
                    # Overflow pool also exhausted: surface the overflow verdict.
                    return overflow_result

            return result

        except Exception as e:
            if (
                self.allow_reserve_fallback
                and self._is_missing_reserve_rpc_error(e)
                and (not self.dry_run)
                and (os.getenv(self.RESERVE_DIRECT_RETRY_ENV, "1").strip().lower() in {"1", "true", "yes", "on"})
            ):
                # Retry via direct REST call with explicit schema headers.
                direct = await self._reserve_via_direct_rest(ctx, attempt_no=attempt_no, payload=payload)
                if direct is not None:
                    if was_cached_missing:
                        self._reserve_rpc_missing_since = 0.0
                        self._missing_rpc_logged.discard("google_ai_reserve")
                    return direct

            if self.allow_reserve_fallback and self._is_missing_reserve_rpc_error(e):
                msg = str(e)
                self._reserve_rpc_missing = True
                self._reserve_rpc_missing_since = _monotonic()
                if "google_ai_reserve" not in self._missing_rpc_logged:
                    self._missing_rpc_logged.add("google_ai_reserve")
                    logger.error(
                        "Supabase RPC google_ai_reserve is missing in this Supabase project "
                        "(PGRST202). Rate limiting via Supabase is disabled; using direct env key "
                        "%s instead. Set %s=0 to fail hard. error=%s",
                        self.default_env_var_name,
                        self.RESERVE_FALLBACK_ENV,
                        msg,
                    )
                self._log_event(
                    "google_ai.reserve_fallback_no_rpc",
                    ctx,
                    attempt_no=attempt_no,
                    error=msg[:500],
                )
                await self._notify_incident(
                    "reserve_rpc_missing",
                    ctx=ctx,
                    severity="warning",
                    message=(
                        "Supabase RPC google_ai_reserve missing; "
                        "switched to process-local limiter fallback (direct API key)."
                    ),
                    details={"error": msg[:500]},
                )
                if allow_local_fallback:
                    return await self._local_reserve(
                        ctx,
                        attempt_no=attempt_no,
                        key_alias="local-fallback",
                        blocked_reason="reserve_rpc_missing",
                    )
                return ReserveResult(ok=False, blocked_reason="reserve_rpc_missing")
            if (
                self.allow_reserve_fallback
                and self.allow_local_limiter_on_reserve_error
                and allow_local_fallback
            ):
                msg = str(e)
                logger.warning("Reserve RPC failed; using local limiter fallback. error=%s", msg)
                await self._notify_incident(
                    "reserve_rpc_error_fallback",
                    ctx=ctx,
                    severity="warning",
                    message=f"Reserve RPC failed; using local limiter fallback: {e}",
                    details={"error": msg[:500]},
                )
                return await self._local_reserve(
                    ctx,
                    attempt_no=attempt_no,
                    key_alias="local-fallback-reserve-error",
                    blocked_reason="reserve_rpc_error",
                )
            logger.error("Failed to call google_ai_reserve: %s", e)
            await self._notify_incident(
                "reserve_rpc_error",
                ctx=ctx,
                severity="critical",
                message=f"Reserve RPC failed: {e}",
                details={"error": str(e)[:500]},
            )
            raise ReservationError(f"Reserve RPC failed: {e}")

    async def _reserve_via_direct_rest(
        self,
        ctx: RequestContext,
        *,
        attempt_no: int,
        payload: dict[str, Any],
    ) -> ReserveResult | None:
        """Call google_ai_reserve via REST endpoint, forcing schema headers.

        This is a fallback for environments where Supabase client is configured with
        a different schema (e.g. 'private') and PostgREST returns 404 for an RPC
        that exists in 'public'.
        """
        # The limiter ledger is an independent security boundary. Never retry
        # its RPC against a general/storage/personalization Supabase project.
        base_url = (
            os.getenv(GOOGLE_AI_LIMITER_SUPABASE_URL_ENV) or ""
        ).strip().rstrip("/")
        key = (
            os.getenv(GOOGLE_AI_LIMITER_SUPABASE_SERVICE_KEY_ENV) or ""
        ).strip()
        if not base_url or not key:
            return None
        schema = (os.getenv(self.RESERVE_DIRECT_SCHEMA_ENV) or "public").strip() or "public"
        endpoint = f"{base_url}/rest/v1/rpc/google_ai_reserve"
        headers = {
            "apikey": key,
            "Authorization": f"Bearer {key}",
            "Content-Type": "application/json",
            "Accept": "application/json",
            "Accept-Profile": schema,
            "Content-Profile": schema,
        }

        def _do() -> tuple[int, str]:
            import requests

            resp = requests.post(endpoint, headers=headers, json=payload, timeout=20)
            return int(resp.status_code), resp.text or ""

        try:
            status, body = await asyncio.to_thread(_do)
        except Exception as exc:
            self._log_event(
                "google_ai.reserve_direct_error",
                ctx,
                attempt_no=attempt_no,
                error=str(exc)[:300],
            )
            return None

        if status == 404:
            # Still missing in this schema/project.
            return None
        if status >= 400:
            self._log_event(
                "google_ai.reserve_direct_http_error",
                ctx,
                attempt_no=attempt_no,
                status=status,
                body_head=(body or "").replace("\n", " ")[:240],
            )
            return None

        try:
            data = json.loads(body) if body else {}
            if isinstance(data, list) and data:
                data = data[0]
            if not isinstance(data, dict):
                return None
        except Exception:
            return None

        self._log_event(
            "google_ai.reserve_direct_ok",
            ctx,
            attempt_no=attempt_no,
            status=status,
            schema=schema,
        )
        if data.get("ok") and not data.get("key_alias"):
            data = {**data, "key_alias": f"direct:{schema}"}
        return self._reserve_result_from_data(data)

    def _read_local_limit(self, name: str, default: int) -> int:
        raw = (os.getenv(name) or "").strip()
        if not raw:
            return default
        try:
            return max(1, int(float(raw)))
        except Exception:
            return default

    async def _local_reserve(
        self,
        ctx: RequestContext,
        *,
        attempt_no: int,
        key_alias: str,
        blocked_reason: str,
    ) -> ReserveResult:
        """Process-local limiter used when Supabase reserve RPC is missing/flaky."""
        rpm_limit = self._read_local_limit(self.LOCAL_RPM_ENV, 15)
        tpm_limit = self._read_local_limit(self.LOCAL_TPM_ENV, 12000)
        rpd_limit = self._read_local_limit(self.LOCAL_RPD_ENV, 5000)

        now = time.time()
        minute_bucket = int(now // 60) * 60
        day_bucket = datetime.fromtimestamp(now, timezone.utc).date().isoformat()
        required_tpm = max(1, int(ctx.reserved_tpm))

        async with self._local_limiter_lock:
            if self._local_limiter_minute_bucket != minute_bucket:
                self._local_limiter_minute_bucket = minute_bucket
                self._local_limiter_used_rpm = 0
                self._local_limiter_used_tpm = 0
            if self._local_limiter_day_bucket != day_bucket:
                self._local_limiter_day_bucket = day_bucket
                self._local_limiter_used_rpd = 0

            limits = {"rpd": rpd_limit, "rpm": rpm_limit, "tpm": tpm_limit}
            used_before = {
                "rpd": self._local_limiter_used_rpd,
                "rpm": self._local_limiter_used_rpm,
                "tpm": self._local_limiter_used_tpm,
            }

            if self._local_limiter_used_rpd + 1 > rpd_limit:
                midnight = (
                    datetime.fromtimestamp(now, timezone.utc)
                    .replace(hour=0, minute=0, second=0, microsecond=0)
                    + timedelta(days=1)
                )
                retry_after_ms = max(1000, int((midnight.timestamp() - now) * 1000))
                return ReserveResult(
                    ok=False,
                    env_var_name=self.default_env_var_name,
                    key_alias=key_alias,
                    minute_bucket=datetime.fromtimestamp(minute_bucket, timezone.utc).isoformat(),
                    day_bucket=day_bucket,
                    limits=limits,
                    used_after=used_before,
                    blocked_reason="rpd",
                    retry_after_ms=retry_after_ms,
                )
            if self._local_limiter_used_rpm + 1 > rpm_limit:
                retry_after_ms = max(250, int((minute_bucket + 60 - now) * 1000))
                return ReserveResult(
                    ok=False,
                    env_var_name=self.default_env_var_name,
                    key_alias=key_alias,
                    minute_bucket=datetime.fromtimestamp(minute_bucket, timezone.utc).isoformat(),
                    day_bucket=day_bucket,
                    limits=limits,
                    used_after=used_before,
                    blocked_reason="rpm",
                    retry_after_ms=retry_after_ms,
                )
            if self._local_limiter_used_tpm + required_tpm > tpm_limit:
                retry_after_ms = max(250, int((minute_bucket + 60 - now) * 1000))
                return ReserveResult(
                    ok=False,
                    env_var_name=self.default_env_var_name,
                    key_alias=key_alias,
                    minute_bucket=datetime.fromtimestamp(minute_bucket, timezone.utc).isoformat(),
                    day_bucket=day_bucket,
                    limits=limits,
                    used_after=used_before,
                    blocked_reason="tpm",
                    retry_after_ms=retry_after_ms,
                )

            self._local_limiter_used_rpd += 1
            self._local_limiter_used_rpm += 1
            self._local_limiter_used_tpm += required_tpm
            used_after = {
                "rpd": self._local_limiter_used_rpd,
                "rpm": self._local_limiter_used_rpm,
                "tpm": self._local_limiter_used_tpm,
            }

            reserve = ReserveResult(
                ok=True,
                env_var_name=self.default_env_var_name,
                key_alias=key_alias,
                minute_bucket=datetime.fromtimestamp(minute_bucket, timezone.utc).isoformat(),
                day_bucket=day_bucket,
                limits=limits,
                used_after=used_after,
                blocked_reason=blocked_reason,
                retry_after_ms=None,
            )

        self._log_event("google_ai.reserve_local_fallback_ok", ctx, attempt_no=attempt_no, reserve=reserve)
        return reserve

    @staticmethod
    def _is_missing_reserve_rpc_error(error: Exception) -> bool:
        return GoogleAIClient._is_missing_rpc_error(error, "google_ai_reserve")

    @staticmethod
    def _is_missing_rpc_error(error: Exception, rpc_name: str) -> bool:
        message = str(error).lower()
        rpc_name_l = rpc_name.lower()
        if rpc_name_l not in message:
            return False
        markers = (
            "pgrst202",
            "route post:/rpc/",
            "not found",
            "schema cache",
        )
        return any(marker in message for marker in markers)
    
    async def _mark_sent(self, ctx: RequestContext, attempt_no: int) -> None:
        """Mark request as sent (before calling provider)."""
        if not self.supabase:
            return
        if self._mark_sent_rpc_missing:
            return
        request_uid = ctx.request_uid

        try:
            await self._call_supabase_rpc_with_retries(
                "google_ai_mark_sent",
                {
                    "p_request_uid": request_uid,
                    "p_attempt_no": attempt_no,
                },
                log_label="mark_sent",
            )
        except Exception as e:
            message = str(e)
            if self._is_missing_rpc_error(e, "google_ai_mark_sent"):
                self._mark_sent_rpc_missing = True
                if "google_ai_mark_sent" not in self._missing_rpc_logged:
                    self._missing_rpc_logged.add("google_ai_mark_sent")
                    logger.warning(
                        "Supabase RPC google_ai_mark_sent is missing (PGRST202). "
                        "Will skip it for the rest of the process. error=%s",
                        message,
                    )
                return
            logger.warning("Failed to mark_sent: %s", e)
            await self._notify_incident(
                "mark_sent_rpc_error",
                ctx=ctx,
                severity="warning",
                message=message,
                details={"attempt_no": attempt_no, "rpc": "google_ai_mark_sent"},
            )
    
    async def _finalize(
        self,
        ctx: RequestContext,
        attempt_no: int,
        usage: Optional[UsageInfo],
        duration_ms: int,
        error: Optional[ProviderError] = None,
    ) -> None:
        """Finalize request (record usage, reconcile TPM)."""
        if not self.supabase:
            return

        legacy_payload = {
            "p_request_uid": ctx.request_uid,
            "p_api_key_id": ctx.api_key_id,
            "p_model": ctx.model,
            "p_actual_input_tokens": usage.input_tokens if usage else None,
            "p_actual_output_tokens": usage.output_tokens if usage else None,
            "p_status": "success" if not error else "failed",
        }

        if self._finalize_rpc_missing:
            await self._finalize_legacy(legacy_payload)
            return

        payload = {
            "p_request_uid": ctx.request_uid,
            "p_attempt_no": attempt_no,
            "p_usage_input_tokens": usage.input_tokens if usage else None,
            "p_usage_output_tokens": usage.output_tokens if usage else None,
            "p_usage_total_tokens": usage.total_tokens if usage else None,
            "p_duration_ms": duration_ms,
            "p_provider_status": "succeeded" if not error else "failed",
            "p_error_type": error.error_type if error else None,
            "p_error_code": error.error_code if error else None,
            "p_error_message": error.error_message if error else None,
        }

        try:
            await self._call_supabase_rpc_with_retries(
                "google_ai_finalize",
                payload,
                log_label="finalize",
            )
            return
        except Exception as e:
            if not self._is_missing_rpc_error(e, "google_ai_finalize"):
                logger.warning("Failed to finalize: %s", e)
                await self._notify_incident(
                    "finalize_rpc_error",
                    ctx=ctx,
                    severity="warning",
                    message=str(e),
                    details={"attempt_no": attempt_no, "rpc": "google_ai_finalize"},
                )
                return
            logger.info("google_ai_finalize missing, falling back to finalize_google_ai_usage")
            # Don't try google_ai_finalize again in this process.
            self._finalize_rpc_missing = True

        await self._finalize_legacy(legacy_payload)

    async def _finalize_legacy(self, legacy_payload: dict[str, Any]) -> None:
        """Legacy finalize fallback for Supabase projects without google_ai_finalize."""
        if self._legacy_finalize_rpc_missing:
            return

        try:
            self.supabase.rpc("finalize_google_ai_usage", legacy_payload).execute()
        except Exception as legacy_error:
            if self._is_missing_rpc_error(legacy_error, "finalize_google_ai_usage"):
                self._legacy_finalize_rpc_missing = True
                if "finalize_google_ai_usage" not in self._missing_rpc_logged:
                    self._missing_rpc_logged.add("finalize_google_ai_usage")
                    logger.warning(
                        "Supabase RPC finalize_google_ai_usage is missing (PGRST202). "
                        "Finalize is disabled for the rest of the process. error=%s",
                        legacy_error,
                    )
                return
            logger.warning("Failed to finalize_google_ai_usage: %s", legacy_error)
    
    async def _call_provider(
        self,
        api_key: str,
        model: str,
        prompt: Any,
        generation_config: Optional[dict],
        safety_settings: Optional[list],
        max_output_tokens: Optional[int],
        provider_timeout_seconds: Optional[float] = None,
        function_calls_out: Optional[list[dict[str, Any]]] = None,
        candidate_content_out: Optional[list[Any]] = None,
    ) -> tuple[str, UsageInfo]:
        """Call Google AI provider."""
        # Build generation config
        config = dict(generation_config or {})
        if max_output_tokens and "max_output_tokens" not in config:
            config["max_output_tokens"] = max_output_tokens
        
        # Create model:
        # - google.generativeai expects model_name like "models/gemma-3-27b-it"
        # - For Gemma, "-it" is the tested interactive-tuned variant in this project.
        # - For Gemini, use the model name as-is (no "-it" suffix).
        _provider_model, model_name = self._resolve_provider_model(model)

        if self.consumer in {"event_parse", "smart_update", "tg_event_publish", "event_topics"} and monitoring_attempt_cap():
            thinking = {
                "gemini-2.5-flash": {"thinking_budget": 0},
                "gemini-3.6-flash": {"thinking_level": "minimal"},
            }.get(self._normalize_rate_limit_model(model))
            if thinking:
                config.setdefault("thinking_config", thinking)

        # Hosted Gemma 4 thinking is enabled unless callers opt out through the
        # API. Most repository consumers are bounded extraction, validation,
        # and rewrite stages; private thoughts can otherwise consume their
        # complete output allowance and yield an empty MAX_TOKENS response.
        # Preserve an explicit caller choice, but default to Google's documented
        # Gemma 4 off switch.
        if self._is_gemma4_model(model_name) or self._is_gemma4_model(model):
            config.setdefault(
                "thinking_config",
                {"thinking_level": "minimal"},
            )

        # Gemma 3 frequently rejects native JSON-mode knobs, while Gemma 4
        # benefits from native structured output contracts. Keep the old guard
        # for pre-Gemma-4 models, but allow `response_mime_type` /
        # `response_schema` through for Gemma 4.
        if "response_schema_name" in config:
            config.pop("response_schema_name", None)
        if self._is_gemma_model(model_name) or self._is_gemma_model(model):
            stripped = []
            if self._is_gemma4_model(model_name) or self._is_gemma4_model(model):
                pass
            else:
                for key in ("response_mime_type", "response_schema"):
                    if key in config:
                        stripped.append(key)
                        config.pop(key, None)
            if stripped:
                logger.info(
                    "google_ai: stripped_generation_config model=%s provider_model=%s stripped=%s",
                    model,
                    model_name,
                    ",".join(stripped),
                )

        # Generate content. Prefer the current google.genai SDK; fall back to
        # deprecated google.generativeai only if the new SDK is unavailable in a
        # local/dev environment.
        # Unit tests and a few local probes inject `client._genai` with a fake
        # legacy module. Respect that injection instead of preferring the real
        # new SDK and accidentally making network calls with test keys.
        new_sdk = None if self._genai is not None else self.genai_new
        if new_sdk is not None:
            new_config = dict(config)
            if safety_settings and "safety_settings" not in new_config:
                new_config["safety_settings"] = safety_settings
            client_kwargs: dict[str, Any] = {}
            if self.hard_single_provider_attempt:
                # HttpRetryOptions.attempts includes the original request; 1
                # therefore disables SDK-internal retries and makes the
                # feature-level physical-send counter authoritative.
                client_kwargs["http_options"] = {
                    "retry_options": {"attempts": 1},
                }
            gen_client = new_sdk.Client(api_key=api_key, **client_kwargs)
            provider_call = gen_client.aio.models.generate_content(
                model=model_name,
                contents=prompt,
                config=new_config or None,
            )
        else:
            if self.hard_single_provider_attempt:
                raise ProviderError(
                    error_type="provider_sdk_unavailable",
                    error_message=(
                        "google.genai is required for a hard single-attempt "
                        "provider budget; legacy SDK fallback is disabled"
                    ),
                    retryable=False,
                )
            self.genai.configure(api_key=api_key)
            gen_model = self.genai.GenerativeModel(model_name)
            provider_call = gen_model.generate_content_async(
                prompt,
                generation_config=config,
                safety_settings=safety_settings,
            )
        # Capture the timeout locally so the error message reports the value
        # that was actually in effect when ``wait_for`` was armed. Smart Update
        # mutates ``self.provider_timeout_seconds`` per-stage (set in a try /
        # finally pair around each call); under concurrent or rapidly
        # successive stages a different caller's ``finally`` can reset the
        # attribute back to ``0.0`` while this call is still inside
        # ``wait_for``. Reading the attribute in the ``except`` branch then
        # surfaced as ``timed out after 0.0s`` even when the real cap was,
        # say, 70s — observed on label ``telegraph_render_remove_logistics``
        # on 2026-05-08, INC-2026-05-08.
        timeout_sec = float(self.provider_timeout_seconds or 0.0)
        if provider_timeout_seconds is not None and provider_timeout_seconds > 0:
            timeout_sec = min(timeout_sec, provider_timeout_seconds) if timeout_sec > 0 else provider_timeout_seconds
        if timeout_sec > 0:
            try:
                response = await asyncio.wait_for(
                    provider_call,
                    timeout=timeout_sec,
                )
            except asyncio.TimeoutError as exc:
                raise TimeoutError(
                    f"Google AI provider call timed out after {timeout_sec:.1f}s"
                ) from exc
        else:
            response = await provider_call
        
        def _get_usage(resp: Any) -> UsageInfo:
            usage = UsageInfo()
            meta = getattr(resp, "usage_metadata", None)
            if not meta:
                return usage
            try:
                if isinstance(meta, dict):
                    usage.input_tokens = int(meta.get("prompt_token_count") or 0)
                    usage.output_tokens = int(meta.get("candidates_token_count") or 0)
                    usage.thought_tokens = int(meta.get("thoughts_token_count") or 0)
                    usage.total_tokens = int(meta.get("total_token_count") or 0)
                else:
                    usage.input_tokens = int(getattr(meta, "prompt_token_count", 0) or 0)
                    usage.output_tokens = int(getattr(meta, "candidates_token_count", 0) or 0)
                    usage.thought_tokens = int(
                        getattr(meta, "thoughts_token_count", 0) or 0
                    )
                    usage.total_tokens = int(getattr(meta, "total_token_count", 0) or 0)
            except Exception:
                # Best-effort only; token accounting must not break requests.
                pass
            return usage

        def _response_scalar(resp: Any, *names: str) -> Optional[str]:
            for name in names:
                value = getattr(resp, name, None)
                if value is None and isinstance(resp, dict):
                    value = resp.get(name)
                if isinstance(value, (str, int)) and str(value).strip():
                    return str(value).strip()
            return None

        def _request_id(resp: Any) -> Optional[str]:
            direct = _response_scalar(resp, "request_id", "requestId")
            if direct:
                return direct
            # google.genai may expose transport headers through sdk_http_response.
            # Read only known scalar headers; never stringify the response.
            http_response = getattr(resp, "sdk_http_response", None)
            headers = getattr(http_response, "headers", None)
            if headers is not None:
                for name in ("x-request-id", "x-goog-request-id"):
                    try:
                        value = headers.get(name)
                    except Exception:
                        value = None
                    if isinstance(value, str) and value.strip():
                        return value.strip()
            return None

        def _normalized_finish_reason(value: Any) -> Optional[str]:
            if value is None:
                return None
            raw = getattr(value, "name", None) or str(value)
            normalized = str(raw or "").strip().upper()
            if "." in normalized:
                normalized = normalized.rsplit(".", 1)[-1]
            return normalized or None

        def _finish_reasons(resp: Any) -> list[str]:
            out: list[str] = []
            for cand in list(getattr(resp, "candidates", None) or []):
                value = getattr(cand, "finish_reason", None)
                if value is None and isinstance(cand, dict):
                    value = cand.get("finish_reason")
                normalized = _normalized_finish_reason(value)
                if normalized:
                    out.append(normalized)
            return out

        def _extract_text(resp: Any) -> str:
            # Newer responses often store content in candidates[].content.parts[].text.
            # Gemma 4 may emit thought-channel parts; those must not leak into
            # parsed JSON, persisted history, or public operator paths.
            parts: list[str] = []
            cands = getattr(resp, "candidates", None)
            if cands:
                for cand in list(cands):
                    content = getattr(cand, "content", None)
                    if content is None and isinstance(cand, dict):
                        content = cand.get("content")
                    if content is None:
                        continue
                    cand_parts = getattr(content, "parts", None)
                    if cand_parts is None and isinstance(content, dict):
                        cand_parts = content.get("parts")
                    if cand_parts:
                        for part in list(cand_parts):
                            thought = getattr(part, "thought", None)
                            if thought is None and isinstance(part, dict):
                                thought = part.get("thought")
                            if thought:
                                continue
                            t = getattr(part, "text", None)
                            if t is None and isinstance(part, dict):
                                t = part.get("text")
                            if isinstance(t, str):
                                parts.append(t)
                    else:
                        t = getattr(content, "text", None)
                        if isinstance(t, str):
                            parts.append(t)
            if assembled_text := "".join(parts).strip():
                return assembled_text

            # Old `google.generativeai`: response.text
            try:
                text = getattr(resp, "text", None)
                if isinstance(text, str) and text.strip():
                    return text.strip()
            except Exception:
                pass

            # No usable answer text. This happens when the model returns only
            # thought-channel parts (e.g. Gemma 4 spent the whole output-token
            # budget "thinking" and never emitted an answer part) or an otherwise
            # empty candidate. NEVER stringify the raw SDK response here: str(resp)
            # dumps the entire GenerateContentResponse repr (thought text, token
            # counts, http headers) and callers treat that as model output, which
            # is exactly how the SDK repr leaked into public posts. It also
            # silently defeats the empty_response guard below. Return "" so the
            # caller raises ProviderError and retries / falls back.
            return ""

        def _field(value: Any, key: str) -> Any:
            return value.get(key) if isinstance(value, dict) else getattr(value, key, None)

        def _extract_function_calls(resp: Any) -> list[dict[str, Any]]:
            calls: list[dict[str, Any]] = []
            for candidate in getattr(resp, "candidates", None) or []:
                for part in _field(_field(candidate, "content"), "parts") or []:
                    call, name = _field(part, "function_call"), None
                    name = _field(call, "name")
                    if not _field(part, "thought") and isinstance(name, str) and name:
                        item = {"name": name, "args": _field(call, "args") or {}}
                        if call_id := _field(call, "id"): item["id"] = call_id
                        calls.append(item)
            return calls

        def _diagnose_empty(resp: Any) -> str:
            """Best-effort, repr-safe summary of why extraction yielded no text.

            Must not embed the raw response (that is the leak we are fixing): only
            small scalar signals (finish reasons, whether any thought-only part was
            present, token counts) so the failure is visible in logs/metrics.
            """
            finish_reasons: list[str] = []
            had_thought_part = False
            had_any_part = False
            try:
                for cand in list(getattr(resp, "candidates", None) or []):
                    fr = getattr(cand, "finish_reason", None)
                    if fr is None and isinstance(cand, dict):
                        fr = cand.get("finish_reason")
                    if fr is not None:
                        normalized = _normalized_finish_reason(fr)
                        if normalized:
                            finish_reasons.append(normalized)
                    content = getattr(cand, "content", None)
                    if content is None and isinstance(cand, dict):
                        content = cand.get("content")
                    cand_parts = getattr(content, "parts", None)
                    if cand_parts is None and isinstance(content, dict):
                        cand_parts = content.get("parts")
                    for part in list(cand_parts or []):
                        had_any_part = True
                        th = getattr(part, "thought", None)
                        if th is None and isinstance(part, dict):
                            th = part.get("thought")
                        if th:
                            had_thought_part = True
            except Exception:
                pass
            meta = getattr(resp, "usage_metadata", None)
            thoughts_tokens = getattr(meta, "thoughts_token_count", None) if meta else None
            return (
                f"finish_reasons={finish_reasons or None} "
                f"thought_only={had_thought_part and not response_text and had_any_part} "
                f"thoughts_token_count={thoughts_tokens}"
            )

        usage = _get_usage(response)
        finish_reasons = _finish_reasons(response)
        usage.finish_reason = ",".join(finish_reasons) if finish_reasons else None
        usage.provider_response_id = _response_scalar(response, "response_id", "id")
        usage.provider_request_id = _request_id(response)
        usage.provider_model_version = _response_scalar(
            response,
            "model_version",
            "modelVersion",
        )
        response_text = _extract_text(response)
        if function_calls_out is not None:
            extracted_calls = _extract_function_calls(response)
            function_calls_out.extend(extracted_calls)
            if extracted_calls and candidate_content_out is not None:
                candidates = _field(response, "candidates") or []
                if candidates:
                    candidate_content_out.append(_field(candidates[0], "content"))
        if "MAX_TOKENS" in finish_reasons:
            raise ProviderError(
                error_type="output_truncated",
                error_code="MAX_TOKENS",
                error_message=(
                    "Provider response reached the output token ceiling; "
                    "partial content is not a successful semantic result"
                ),
                retryable=True,
                finish_reason="MAX_TOKENS",
                provider_response_id=usage.provider_response_id,
                provider_request_id=usage.provider_request_id,
                provider_model_version=usage.provider_model_version,
                usage=usage,
            )
        known_finish_reasons = {
            "STOP",
            "MAX_TOKENS",
            "SAFETY",
            "RECITATION",
            "LANGUAGE",
            "OTHER",
            "BLOCKLIST",
            "PROHIBITED_CONTENT",
            "SPII",
            "MALFORMED_FUNCTION_CALL",
            "IMAGE_SAFETY",
            "IMAGE_PROHIBITED_CONTENT",
            "IMAGE_OTHER",
            "NO_IMAGE",
            "IMAGE_RECITATION",
            "UNEXPECTED_TOOL_CALL",
            "TOO_MANY_TOOL_CALLS",
            "MISSING_THOUGHT_SIGNATURE",
        }
        malformed_finish = next(
            (reason for reason in finish_reasons if reason not in known_finish_reasons),
            None,
        )
        if malformed_finish is not None:
            raise ProviderError(
                error_type="invalid_finish_reason",
                error_code=malformed_finish,
                error_message="Provider returned an unrecognized finish reason",
                retryable=True,
                finish_reason=malformed_finish,
                provider_response_id=usage.provider_response_id,
                provider_request_id=usage.provider_request_id,
                provider_model_version=usage.provider_model_version,
                usage=usage,
            )
        non_success_finish = next(
            (reason for reason in finish_reasons if reason != "STOP"),
            None,
        )
        if non_success_finish is not None:
            raise ProviderError(
                error_type="provider_finish_non_success",
                error_code=non_success_finish,
                error_message="Provider response has a non-success finish reason",
                retryable=non_success_finish in {"OTHER"},
                finish_reason=non_success_finish,
                provider_response_id=usage.provider_response_id,
                provider_request_id=usage.provider_request_id,
                provider_model_version=usage.provider_model_version,
                usage=usage,
            )
        if not response_text and not function_calls_out:
            diag = _diagnose_empty(response)
            logger.warning(
                "google_ai.empty_response requested_model=%s provider_model_name=%s %s",
                model,
                model_name,
                diag,
            )
            raise ProviderError(
                error_type="empty_response",
                error_message=(
                    "Provider returned empty text "
                    f"(requested_model={model}, provider_model_name={model_name}; {diag})"
                ),
                retryable=True,
                finish_reason=usage.finish_reason,
                provider_response_id=usage.provider_response_id,
                provider_request_id=usage.provider_request_id,
                provider_model_version=usage.provider_model_version,
                usage=usage,
            )
        return response_text, usage
    
    def _get_api_key(self, env_var_name: Optional[str]) -> Optional[str]:
        """Get API key from environment or secrets provider."""
        name = env_var_name or self.default_env_var_name or "GOOGLE_API_KEY"

        aliases = self._default_env_aliases(name) or [name]
        if self.secrets_provider:
            for alias in aliases:
                value = self.secrets_provider.get_secret(alias)
                if value:
                    return value

        for alias in aliases:
            value = os.getenv(alias)
            if value:
                return value
        return None

    def _prompt_estimate_components(self, prompt: Any) -> tuple[str, int]:
        if isinstance(prompt, str):
            return prompt, 0
        if isinstance(prompt, (list, tuple)):
            text_parts: list[str] = []
            blob_count = 0
            for item in prompt:
                extracted, item_blob_count = self._prompt_estimate_components(item)
                if extracted:
                    text_parts.append(extracted)
                blob_count += item_blob_count
            return "\n".join(text_parts), blob_count
        if isinstance(prompt, dict):
            text_parts: list[str] = []
            blob_count = 0
            parts_value = prompt.get("parts")
            if isinstance(parts_value, (list, tuple)):
                extracted, nested_blob_count = self._prompt_estimate_components(parts_value)
                if extracted:
                    text_parts.append(extracted)
                blob_count += nested_blob_count
            for key in ("text", "prompt", "content"):
                value = prompt.get(key)
                if isinstance(value, str):
                    if value.strip():
                        text_parts.append(value.strip())
                    continue
                if isinstance(value, (list, tuple)):
                    extracted, nested_blob_count = self._prompt_estimate_components(value)
                    if extracted:
                        text_parts.append(extracted)
                    blob_count += nested_blob_count
            if "inline_data" in prompt or (
                isinstance(prompt.get("mime_type"), str) and prompt.get("data") is not None
            ):
                blob_count += 1
            if text_parts:
                return "\n".join(text_parts), blob_count
            return "", blob_count
        return str(prompt or ""), 0

    def _prompt_text_for_estimate(self, prompt: Any) -> str:
        text, _blob_count = self._prompt_estimate_components(prompt)
        return text

    async def count_input_tokens_async(
        self,
        *,
        model: str,
        prompt: Any,
        api_key: Optional[str] = None,
    ) -> InputTokenCount:
        """Count input tokens with Google's countTokens API, safely falling back.

        countTokens counts only the supplied input and never changes the
        generation output ceiling.  Failure is deliberately non-terminal:
        admission uses the existing conservative local estimator and records
        the fallback source/error type for telemetry.
        """

        _provider_model, model_name = self._resolve_provider_model(model)
        selected_key = api_key or self._get_api_key(self.default_env_var_name)
        if not selected_key:
            return InputTokenCount(
                tokens=self._estimate_prompt_tokens(prompt),
                source="heuristic_fallback",
                provider_model_name=model_name,
                fallback_error_type="missing_api_key",
            )
        try:
            new_sdk = None if self._genai is not None else self.genai_new
            if new_sdk is not None:
                client_kwargs: dict[str, Any] = {}
                if self.hard_single_provider_attempt:
                    client_kwargs["http_options"] = {
                        "retry_options": {"attempts": 1},
                    }
                count_client = new_sdk.Client(api_key=selected_key, **client_kwargs)
                result = await count_client.aio.models.count_tokens(
                    model=model_name,
                    contents=prompt,
                )
            else:
                self.genai.configure(api_key=selected_key)
                count_model = self.genai.GenerativeModel(model_name)
                count_method = getattr(count_model, "count_tokens_async", None)
                if count_method is None:
                    count_method = getattr(count_model, "count_tokens", None)
                if count_method is None:
                    raise RuntimeError("provider SDK does not expose count_tokens")
                result = count_method(prompt)
                if hasattr(result, "__await__"):
                    result = await result
            raw_total = (
                result.get("total_tokens")
                if isinstance(result, dict)
                else getattr(result, "total_tokens", None)
            )
            total = int(raw_total or 0)
            if total < 1:
                raise ValueError("count_tokens returned no positive total_tokens")
            return InputTokenCount(
                tokens=total,
                source="provider_count_tokens",
                provider_model_name=model_name,
            )
        except Exception as exc:
            logger.warning(
                "google_ai.count_tokens_fallback model=%s error_type=%s",
                model_name,
                type(exc).__name__,
            )
            return InputTokenCount(
                tokens=self._estimate_prompt_tokens(prompt),
                source="heuristic_fallback",
                provider_model_name=model_name,
                fallback_error_type=type(exc).__name__,
            )

    def _estimate_prompt_tokens(self, prompt: Any) -> int:
        """Best-effort token estimate for prompts.

        We can't depend on provider-side countTokens here (it would also require
        an API call). We use conservative byte/char heuristics because long
        Cyrillic/OCR prompts can tokenize much denser than a simple bytes/4
        estimate and otherwise slip past reserve() only to hit provider 429.
        """
        prompt_text, blob_count = self._prompt_estimate_components(prompt)
        if not prompt_text and blob_count <= 0:
            return 1
        try:
            size = len(prompt_text.encode("utf-8", errors="ignore"))
        except Exception:
            size = len(prompt_text)
        chars = len(prompt_text)
        non_ascii = sum(1 for ch in prompt_text if ord(ch) > 127)
        non_ascii_ratio = (non_ascii / chars) if chars > 0 else 0.0

        bytes_est = size / float(self._BYTES_PER_TOKEN_ESTIMATE)
        if non_ascii_ratio >= 0.30:
            chars_est = chars * 0.72
            bytes_est = size / 2.6
        else:
            chars_est = chars * 0.30

        est = int(max(bytes_est, chars_est))
        # Add overhead for JSON, escaping, and tokenization variance.
        est = int(est * 1.15) + 50
        if blob_count > 0:
            est += blob_count * int(self.DEFAULT_MULTIMODAL_IMAGE_TOKENS)
        return max(1, est)


    def _calculate_reserved_embedding_tpm(self, text: Any) -> int:
        input_est = self._estimate_prompt_tokens(text)
        extra = self._read_int_env("GOOGLE_AI_EMBEDDING_TPM_RESERVE_EXTRA", self.DEFAULT_EMBEDDING_TPM_RESERVE_EXTRA)
        return max(1, int(input_est) + int(extra))

    def _calculate_reserved_tpm(
        self,
        *,
        prompt: Any,
        max_output_tokens: int,
        input_token_count: Optional[InputTokenCount] = None,
        calibration: Optional[TokenReservationCalibration] = None,
        model: Optional[str] = None,
        prompt_version: Optional[str] = None,
    ) -> int:
        """Calculate tokens to reserve for TPM check.

        Input is exact when countTokens evidence is supplied. Completion
        admission is calibrated independently from the semantic output ceiling;
        cold start retains the legacy ceiling + 1000 conservative reservation.
        """
        input_est = (
            max(1, int(input_token_count.tokens))
            if input_token_count is not None
            else self._estimate_prompt_tokens(prompt)
        )
        output_budget = max(1, int(max_output_tokens))
        completion_reservation = output_budget + int(self.DEFAULT_TPM_RESERVE_EXTRA)
        if calibration is not None:
            calibration_matches = (
                self._normalize_rate_limit_model(calibration.model)
                == self._normalize_rate_limit_model(model or "")
                and calibration.consumer == self.consumer
                and bool(prompt_version)
                and calibration.prompt_version == str(prompt_version)
            )
            if calibration_matches:
                completion_reservation = calibration.completion_reservation(
                    output_ceiling_tokens=output_budget,
                )
            else:
                logger.warning(
                    "google_ai.calibration_scope_mismatch model=%s consumer=%s prompt_version=%s",
                    model,
                    self.consumer,
                    prompt_version,
                )
        return input_est + completion_reservation
    
    def _classify_error(self, error: Exception) -> ProviderError:
        """Classify exception into ProviderError."""
        if isinstance(error, ProviderError):
            return error
        error_str = str(error)
        error_lower = error_str.lower()
        error_type = type(error).__name__

        retry_after_ms: Optional[int] = None
        # Gemini/Gemma errors often include "Please retry in <seconds>s."
        m_retry = re.search(r"retry in\s+(\d+(?:\.\d+)?)\s*s", error_lower)
        if m_retry:
            try:
                retry_after_ms = int(float(m_retry.group(1)) * 1000)
            except Exception:
                retry_after_ms = None
        
        # Check for retryable errors
        retryable = any(x in error_lower for x in [
            "timeout",
            "connection",
            "temporary",
            "rate limit",
            "503",
            "502",
            "504",
            "resource_exhausted",
            "unavailable",
            "deadline exceeded",
            "internal",
            "try again",
            "econnreset",
            "connection reset",
            "socket",
        ])
        status_code: Optional[int] = None
        for code in ("429", "500", "502", "503", "504"):
            if code in error_lower:
                try:
                    status_code = int(code)
                except Exception:
                    status_code = None
                break
        # Some exceptions don't include "resource_exhausted" in the string, but
        # the type name is still informative.
        if not retryable and error_type.lower() in {"resourceexhausted", "unavailable"}:
            retryable = True
        if not retryable and status_code == 429:
            retryable = True

        quota_reason: Optional[str] = None
        raw_reason = getattr(error, "reason", None)
        if isinstance(raw_reason, str) and raw_reason.strip():
            quota_reason = raw_reason.strip()
        elif status_code == 429 and "resource_exhausted" in error_lower:
            quota_reason = "RESOURCE_EXHAUSTED"
        
        return ProviderError(
            error_type=error_type,
            error_message=error_str[:500],  # Limit message length
            retryable=retryable,
            status_code=status_code,
            retry_after_ms=retry_after_ms,
            quota_reason=quota_reason,
        )
    
    def _log_event(
        self,
        event: str,
        ctx: RequestContext,
        attempt_no: int = 1,
        **kwargs,
    ) -> None:
        """Log structured event (JSON lines format)."""
        log_data = {
            "ts": datetime.now(timezone.utc).isoformat(),
            "event": event,
            "request_uid": ctx.request_uid,
            "logical_request_uid": ctx.logical_request_uid or ctx.request_uid,
            "attempt_no": attempt_no,
            "consumer": ctx.consumer,
            "account_name": ctx.account_name,
            "model": ctx.model,
            "requested_model": ctx.requested_model or ctx.model,
            "provider_model": ctx.provider_model,
            "provider_model_name": ctx.provider_model_name,
            "invoked_model": ctx.provider_model_name or ctx.requested_model or ctx.model,
            "api_key_id": ctx.api_key_id,
            "quota_scope": ctx.quota_scope,
            "reserved_tpm": ctx.reserved_tpm,
        }
        
        # Add optional fields
        for key, value in kwargs.items():
            if value is not None:
                if hasattr(value, "__dict__"):
                    log_data[key] = value.__dict__
                else:
                    log_data[key] = value
        
        logger.info(json.dumps(log_data, ensure_ascii=False, default=str))
