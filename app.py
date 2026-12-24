import asyncio
import base64
import hmac
import json
import math
import os
import sqlite3
import subprocess
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Literal
from uuid import UUID, uuid4

import psutil
from fastapi import BackgroundTasks, FastAPI, Header, HTTPException, Query
from fastapi.exceptions import RequestValidationError
from fastapi.exception_handlers import request_validation_exception_handler
from fastapi.responses import JSONResponse, StreamingResponse
from pydantic import BaseModel, ConfigDict, Field, SecretStr, ValidationError

from retained_telemetry import legacy_coverage, read_retained

app = FastAPI(title="Rio Agent")

SERVICE = "rio-bot.service"
TOKEN = os.environ["RIO_AGENT_TOKEN"]
EVENT_LOG_PATH = Path(os.getenv("RIO_EVENT_LOG_PATH", "/opt/rio-discord-bot/data/logs/events.jsonl"))
USAGE_LOG_PATH = Path(os.getenv("RIO_USAGE_LOG_PATH", "/opt/rio-discord-bot/data/logs/usage.jsonl"))
BOT_DB_PATH = Path(os.getenv("RIO_BOT_DB_PATH", "/opt/rio-discord-bot/data/rio.sqlite3"))
STATUS_PATH = Path(os.getenv("RIO_STATUS_PATH", "/opt/rio-discord-bot/data/logs/status.json"))
BOT_REPO = Path(os.getenv("RIO_BOT_REPO", "/opt/rio-discord-bot"))
AGENT_REPO = Path(os.getenv("RIO_AGENT_REPO", "/opt/rio-agent"))
BOT_PYTHON = os.getenv("RIO_BOT_PYTHON", str(BOT_REPO / ".venv" / "bin" / "python"))
BOT_DEPLOY_STATUS_PATH = Path(
    os.getenv("RIO_BOT_DEPLOY_STATUS_PATH", "/run/rio-agent/deployments/bot.json")
)
AGENT_DEPLOY_STATUS_PATH = Path(
    os.getenv("RIO_AGENT_DEPLOY_STATUS_PATH", "/run/rio-agent/deployments/agent.json")
)
DEPLOYMENT_STATUS_MAX_AGE_SECONDS = max(
    60, int(os.getenv("RIO_DEPLOYMENT_STATUS_MAX_AGE_SECONDS", "900"))
)
OPERATIONS_PATH = Path(
    os.getenv("RIO_OPERATIONS_PATH", "/opt/rio-agent/data/operations.jsonl")
)
MEMORY_AUDIT_PATH = Path(
    os.getenv("RIO_MEMORY_AUDIT_PATH", "/opt/rio-agent/data/memory-access.jsonl")
)
TELEMETRY_MAX_AGE_SECONDS = max(60, int(os.getenv("RIO_TELEMETRY_MAX_AGE_SECONDS", "900")))
JSONL_READ_MAX_BYTES = max(4096, int(os.getenv("RIO_JSONL_READ_MAX_BYTES", "1048576")))
TELEMETRY_DB_PATH = Path(os.getenv(
    "RIO_TELEMETRY_DB_PATH", str(BOT_DB_PATH.with_name("telemetry.sqlite3"))
))


class DiscordIdentity(BaseModel):
    user_id: str


class RuntimeSettingWrite(BaseModel):
    value: str
    request_id: UUID
    actor_id: str


class RuntimeSettingReset(BaseModel):
    request_id: UUID
    actor_id: str


class PolicyWrite(BaseModel):
    value: str
    request_id: UUID
    actor_id: str


class BotControlRequest(BaseModel):
    actor_id: str
    request_id: UUID


class StartupSettingWrite(BaseModel):
    model_config = ConfigDict(extra="forbid")
    expected: UUID | None = None
    changes: dict[str, str | bool | int | float | None] = Field(max_length=60)
    credentials: dict[Literal["openai", "gemini", "openrouter"], SecretStr | None] = Field(default_factory=dict)
    discard: bool = False
    actor_id: str


class ConsoleContentWrite(BaseModel):
    model_config = ConfigDict(extra="forbid")
    kind: Literal["instruction", "world_fact", "interpretation"]
    action: Literal["add", "edit", "toggle"]
    identifier: str = Field(max_length=64)
    content: str = Field(default="", max_length=1800)
    keywords: str = Field(default="", max_length=1220)
    subjects: str = Field(default="", max_length=1220)
    awareness: str = Field(default="unknown", max_length=30)
    timeline: str = Field(default="", max_length=120)
    enabled: bool = True
    actor_id: str


class StartupPreview(BaseModel):
    text: str = Field(min_length=1, max_length=2000)
    changes: dict[str, str | bool | None] = Field(max_length=10)
    actor_id: str


class StartupSettingApply(BotControlRequest):
    revision: UUID


class PresenceWrite(BaseModel):
    model_config = ConfigDict(extra="forbid")
    mode: Literal["auto", "manual"]
    status: Literal["online", "idle", "dnd", "invisible"]
    activity_type: Literal["playing", "watching", "listening"]
    activity_text: str = Field(min_length=1, max_length=128)
    request_id: UUID
    actor_id: str


class MemoryEvaluationItems(BaseModel):
    total: int = Field(ge=0, strict=True)
    active: int = Field(ge=0, strict=True)
    superseded: int = Field(ge=0, strict=True)
    deleted: int = Field(ge=0, strict=True)
    other_status: int = Field(ge=0, strict=True)


class MemoryEvaluationProvenance(BaseModel):
    active_message_linked: int = Field(ge=0, strict=True)
    active_turn_linked: int = Field(ge=0, strict=True)


class MemoryEvaluationObservation(BaseModel):
    first_item_at: datetime | None
    last_item_at: datetime | None
    elapsed_days: int = Field(ge=0, strict=True)


class MemoryEvaluationReadiness(BaseModel):
    minimum_active_items: int = Field(ge=1, strict=True)
    minimum_days: int = Field(ge=1, strict=True)
    ready_for_metadata_review: bool = Field(strict=True)
    reasons: list[Literal[
        "database_unavailable", "shadow_schema_unavailable", "database_read_failed",
        "insufficient_active_items", "insufficient_observation_days", "invalid_item_timestamp",
        "missing_message_provenance", "missing_turn_provenance", "unknown_lifecycle_status",
    ]]


class MemoryEvaluationReport(BaseModel):
    source_status: Literal["HEALTHY", "UNAVAILABLE"]
    items: MemoryEvaluationItems
    provenance: MemoryEvaluationProvenance
    observation: MemoryEvaluationObservation
    readiness: MemoryEvaluationReadiness


class DeploymentCheck(BaseModel):
    name: str
    status: Literal["passed", "failed", "skipped", "unknown"]
    at: datetime
    detail: str | None = None


class DeploymentStatusRecord(BaseModel):
    schema_version: Literal[1]
    deployment_id: str
    component: Literal["bot", "agent"]
    target_revision: str | None = None
    running_revision: str | None = None
    status: Literal["queued", "running", "succeeded", "failed", "stale", "unknown"]
    phase: str
    started_at: datetime | None = None
    finished_at: datetime | None = None
    verified_at: datetime | None = None
    checks: list[DeploymentCheck] = Field(default_factory=list)
    previous_revision: str | None = None
    log_ref: str | None = None
    error: str | None = None


def run(cmd: list[str]):
    return subprocess.run(
        cmd,
        capture_output=True,
        text=True
    )


def verify_token(authorization: str | None):
    if not authorization:
        raise HTTPException(status_code=401, detail="Unauthorized")

    expected = f"Bearer {TOKEN}"
    if not hmac.compare_digest(authorization, expected):
        raise HTTPException(status_code=401, detail="Unauthorized")


def json_safe(value):
    """Convert persisted runtime data into strict JSON-compatible values."""
    if isinstance(value, float):
        return value if math.isfinite(value) else None
    if isinstance(value, dict):
        return {str(key): json_safe(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [json_safe(item) for item in value]
    return value


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")


def append_operation(record: dict) -> None:
    """Persist minimal, content-free control evidence outside Bot data."""
    try:
        OPERATIONS_PATH.parent.mkdir(parents=True, exist_ok=True)
        with OPERATIONS_PATH.open("a", encoding="utf-8") as handle:
            handle.write(json.dumps(record, separators=(",", ":")) + "\n")
            handle.flush()
            os.fsync(handle.fileno())
    except OSError as exc:
        raise HTTPException(status_code=503, detail="Operation audit is unavailable") from exc


def read_operations(limit: int) -> list[dict]:
    try:
        rows = OPERATIONS_PATH.read_text(encoding="utf-8").splitlines()[-limit:]
    except FileNotFoundError:
        return []
    except OSError as exc:
        raise HTTPException(status_code=503, detail="Operation audit is unavailable") from exc
    records = []
    for row in reversed(rows):
        try:
            value = json.loads(row)
        except json.JSONDecodeError:
            continue
        if isinstance(value, dict):
            records.append(json_safe(value))
    return records


def read_status() -> dict | None:
    try:
        value = json.loads(STATUS_PATH.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return None
    return json_safe(value) if isinstance(value, dict) else None


def read_events(lines: int) -> list[dict]:
    try:
        rows = EVENT_LOG_PATH.read_text(encoding="utf-8").splitlines()[-lines:]
    except OSError:
        return []
    events = []
    for row in rows:
        try:
            value = json.loads(row)
        except json.JSONDecodeError:
            continue
        if isinstance(value, dict):
            events.append(json_safe(value))
    return events


def source_freshness(path: Path) -> dict:
    """Return source state without treating old data as current data."""
    try:
        modified_at = datetime.fromtimestamp(path.stat().st_mtime, timezone.utc)
    except FileNotFoundError:
        return {"status": "UNAVAILABLE", "last_success_at": None, "error_code": "SOURCE_MISSING"}
    except OSError:
        return {"status": "UNAVAILABLE", "last_success_at": None, "error_code": "SOURCE_UNREADABLE"}
    status = "HEALTHY" if datetime.now(timezone.utc) - modified_at <= timedelta(seconds=TELEMETRY_MAX_AGE_SECONDS) else "STALE"
    return {"status": status, "last_success_at": modified_at.isoformat().replace("+00:00", "Z"), "error_code": None}


def read_jsonl(path: Path, limit: int) -> tuple[list[dict], str]:
    """Read a byte- and row-bounded JSONL tail; one corrupt row never fails the source."""
    try:
        size = path.stat().st_size
        with path.open("rb") as handle:
            handle.seek(max(0, size - JSONL_READ_MAX_BYTES))
            chunk = handle.read(JSONL_READ_MAX_BYTES)
    except FileNotFoundError:
        return [], "UNAVAILABLE"
    except OSError:
        return [], "UNAVAILABLE"
    rows = chunk.decode("utf-8", errors="replace").splitlines()
    if size > JSONL_READ_MAX_BYTES:
        rows = rows[1:]
    rows = rows[-limit:]
    values = []
    for row in rows:
        try:
            value = json.loads(row)
        except json.JSONDecodeError:
            continue
        if isinstance(value, dict):
            values.append(value)
    return values, source_freshness(path)["status"]


def safe_trace(row: dict) -> dict:
    allowed = {"at", "schema_version", "event", "turn_id", "operation", "status", "provider",
               "model", "routing", "latency_ms", "tokens", "web_search_calls", "memory_lifecycle",
               "error_type"}
    return {key: json_safe(row[key]) for key in allowed if key in row}


def parse_cursor(cursor: str | None) -> tuple[str, str, str] | None:
    if not cursor:
        return None
    try:
        padding = "=" * (-len(cursor) % 4)
        value = json.loads(base64.urlsafe_b64decode(cursor + padding))
        parsed = (value["at"], value["turn_id"], value["event"])
    except (KeyError, TypeError, ValueError, json.JSONDecodeError):
        raise HTTPException(status_code=422, detail="Invalid cursor") from None
    if not all(isinstance(item, str) for item in parsed):
        raise HTTPException(status_code=422, detail="Invalid cursor")
    return parsed


def encode_cursor(row: dict) -> str:
    value = {key: str(row.get(key, "")) for key in ("at", "turn_id", "event")}
    return base64.urlsafe_b64encode(json.dumps(value, separators=(",", ":")).encode()).decode().rstrip("=")


def validate_period(start: datetime | None, end: datetime | None, *, days: int = 31) -> None:
    if any(value is not None and value.tzinfo is None for value in (start, end)):
        raise HTTPException(status_code=422, detail="Timestamps must include a timezone")
    if start and end and start > end:
        raise HTTPException(status_code=422, detail="from must not be after to")
    if start and end and end - start > timedelta(days=days):
        raise HTTPException(status_code=422, detail=f"Requested period exceeds {days} days")


def within_period(row: dict, start: datetime | None, end: datetime | None) -> bool:
    at = row.get("at")
    if not isinstance(at, str):
        return start is None and end is None
    try:
        value = datetime.fromisoformat(at.replace("Z", "+00:00"))
    except ValueError:
        return False
    if value.tzinfo is None:
        return False
    return (start is None or value >= start) and (end is None or value <= end)


def traces(turn_id: str | None, limit: int, start: datetime | None = None,
           end: datetime | None = None, cursor: str | None = None) -> tuple[list[dict], str, str | None]:
    rows, source = read_jsonl(EVENT_LOG_PATH, limit * 16)
    result = [safe_trace(row) for row in rows if row.get("event", "").startswith("turn.")]
    if turn_id:
        result = [row for row in result if row.get("turn_id") == turn_id]
    result = [row for row in result if within_period(row, start, end)]
    result.sort(key=lambda row: (str(row.get("at", "")), str(row.get("turn_id", "")), str(row.get("event", ""))), reverse=True)
    after = parse_cursor(cursor)
    if after:
        result = [row for row in result if (str(row.get("at", "")), str(row.get("turn_id", "")), str(row.get("event", ""))) < after]
    page = result[:limit]
    return page, source, encode_cursor(page[-1]) if len(result) > limit else None


def usage_analytics(limit: int, group_by: Literal["provider", "model"], start: datetime | None = None,
                    end: datetime | None = None) -> tuple[list[dict], str]:
    rows, source = read_jsonl(USAGE_LOG_PATH, limit * 8)
    return aggregate_usage(rows, group_by, start, end), source


def aggregate_usage(rows, group_by, start=None, end=None):
    groups: dict[str, dict] = {}
    for row in rows:
        if row.get("operation") != "answer" or not within_period(row, start, end):
            continue
        key = str(row.get(group_by) or "unknown")
        group = groups.setdefault(key, {group_by: key, "calls": 0, "errors": 0, "total_tokens": 0,
                                        "latency_ms": [], "unknown_token_calls": 0})
        group["calls"] += 1
        group["errors"] += int(row.get("status") == "error")
        if isinstance(row.get("total_tokens"), int):
            group["total_tokens"] += row["total_tokens"]
        else:
            group["unknown_token_calls"] += 1
        if isinstance(row.get("elapsed_ms"), int):
            group["latency_ms"].append(row["elapsed_ms"])
    result = []
    for group in groups.values():
        latency = sorted(group.pop("latency_ms"))
        group["success_rate"] = (group["calls"] - group["errors"]) / group["calls"]
        group["p50_latency_ms"] = latency[len(latency) // 2] if latency else None
        group["p95_latency_ms"] = latency[min(len(latency) - 1, int(len(latency) * .95))] if latency else None
        result.append(group)
    return result


def read_memory_metadata(limit: int, scope: Literal["channel", "owner_private"] | None = None,
                         cursor: int | None = None, owner_id: str | None = None) -> tuple[list[dict], str, int | None]:
    if not BOT_DB_PATH.exists():
        return [], "UNAVAILABLE", None
    try:
        connection = sqlite3.connect(f"file:{BOT_DB_PATH}?mode=ro", uri=True)
        connection.execute("PRAGMA query_only=ON")
        predicates, values = [], []
        if owner_id is not None:
            predicates.append("owner_id = ?")
            values.append(owner_id)
        if scope:
            predicates.append("disclosure = ?")
            values.append(scope)
        if cursor is not None:
            predicates.append("id < ?")
            values.append(cursor)
        where = f" WHERE {' AND '.join(predicates)}" if predicates else ""
        rows = connection.execute(
            "SELECT id, owner_id, origin_realm, origin_channel_id, kind, disclosure, confidence, created_at "
            f"FROM structured_memory_items{where} ORDER BY id DESC LIMIT ?", (*values, limit + 1)
        ).fetchall()
        connection.close()
    except sqlite3.Error:
        return [], "UNAVAILABLE", None
    result = [dict(zip(("id", "owner_id", "origin_realm", "origin_channel_id", "kind", "disclosure",
                         "confidence", "created_at"), row)) for row in rows[:limit]]
    next_cursor = result[-1]["id"] if len(rows) > limit and result else None
    return result, source_freshness(BOT_DB_PATH)["status"], next_cursor


def read_memory_item_metadata(item_id: int) -> tuple[dict | None, str]:
    """Read only display-safe metadata. Memory content never leaves the Bot DB here."""
    try:
        connection = sqlite3.connect(f"file:{BOT_DB_PATH}?mode=ro", uri=True)
        connection.execute("PRAGMA query_only=ON")
        row = connection.execute(
            "SELECT id, owner_id, origin_realm, origin_channel_id, kind, disclosure, confidence, created_at "
            "FROM structured_memory_items WHERE id = ?", (item_id,)
        ).fetchone()
        connection.close()
    except sqlite3.Error:
        return None, "UNAVAILABLE"
    if row is None:
        return None, source_freshness(BOT_DB_PATH)["status"]
    return dict(zip(("id", "owner_id", "origin_realm", "origin_channel_id", "kind", "disclosure",
                     "confidence", "created_at"), row)), source_freshness(BOT_DB_PATH)["status"]


def read_memory_item_content(item_id: int) -> tuple[dict | None, str]:
    """Explicit administrator read; never load conversations or instantiate Bot Store."""
    try:
        connection = sqlite3.connect(BOT_DB_PATH.resolve().as_uri() + "?mode=ro", uri=True)
        try:
            connection.execute("PRAGMA query_only=ON")
            connection.row_factory = sqlite3.Row
            row = connection.execute(
                "SELECT id, owner_id, owner_type, origin_realm, origin_channel_id, "
                "origin_public_at_capture, kind, content, disclosure, confidence, status, "
                "superseded_by, created_at, updated_at, source_message_ids, source_turn_ids "
                "FROM structured_memory_items WHERE id = ?", (item_id,),
            ).fetchone()
        finally:
            connection.close()
    except sqlite3.Error:
        return None, "UNAVAILABLE"
    if row is None:
        return None, source_freshness(BOT_DB_PATH)["status"]
    item = dict(row)
    item["origin_public_at_capture"] = bool(item["origin_public_at_capture"])
    for field in ("created_at", "updated_at"):
        try:
            timestamp = datetime.fromisoformat(item[field].replace("Z", "+00:00"))
            if timestamp.tzinfo is None:
                timestamp = timestamp.replace(tzinfo=timezone.utc)
            item[field] = timestamp.astimezone(timezone.utc).isoformat()
        except (AttributeError, TypeError, ValueError):
            item[field] = None
    messages = str(item.pop("source_message_ids") or "").split(",")
    turns = str(item.pop("source_turn_ids") or "").split(",")
    guild_id = item["origin_realm"].removeprefix("guild:")
    guild_source = item["origin_realm"].startswith("guild:") and guild_id.isascii() and guild_id.isdecimal()
    channel_id = str(item["origin_channel_id"])
    item["sources"] = []
    for index, message_id in enumerate(messages[:8]):
        if not message_id.strip():
            continue
        turn_id = turns[index].strip() if index < len(turns) else ""
        linkable = guild_source and all(value.isascii() and value.isdecimal()
                                       for value in (channel_id, message_id))
        item["sources"].append({
            "message_id": message_id, "turn_id": turn_id or None,
            "message_url": f"https://discord.com/channels/{guild_id}/{channel_id}/{message_id}"
            if linkable else None,
        })
    # This release's structured writer remains shadow-only; the answer path does not use it.
    item["usage_state"] = "shadow_only"
    return item, source_freshness(BOT_DB_PATH)["status"]


def require_signed_console_admin(
    actor_id: str | None, actor_timestamp: str | None, actor_signature: str | None
) -> str:
    """Verify Console's short-lived, HMAC-bound OAuth identity before sensitive reads."""
    secret = os.getenv("RIO_CONSOLE_IDENTITY_SECRET")
    if not secret:
        raise HTTPException(status_code=503, detail="Memory detail authorization is unavailable")
    if not actor_id or not actor_timestamp or not actor_signature:
        raise HTTPException(status_code=401, detail="Signed Console identity is required")
    try:
        timestamp = datetime.fromisoformat(actor_timestamp.replace("Z", "+00:00"))
    except ValueError:
        raise HTTPException(status_code=401, detail="Invalid Console identity") from None
    if timestamp.tzinfo is None or abs((datetime.now(timezone.utc) - timestamp).total_seconds()) > 300:
        raise HTTPException(status_code=401, detail="Expired Console identity")
    expected = hmac.new(secret.encode(), f"{actor_id}.{actor_timestamp}".encode(), "sha256").hexdigest()
    if not hmac.compare_digest(actor_signature, expected):
        raise HTTPException(status_code=401, detail="Invalid Console identity")
    require_console_admin(actor_id)
    return actor_id


def append_memory_audit(record: dict) -> None:
    try:
        MEMORY_AUDIT_PATH.parent.mkdir(parents=True, exist_ok=True)
        with MEMORY_AUDIT_PATH.open("a", encoding="utf-8") as handle:
            handle.write(json.dumps(record, separators=(",", ":")) + "\n")
            handle.flush()
            os.fsync(handle.fileno())
    except OSError as exc:
        raise HTTPException(status_code=503, detail="Memory access audit is unavailable") from exc


def unknown_deployment_status(component: Literal["bot", "agent"], detail: str) -> dict:
    return DeploymentStatusRecord(
        schema_version=1,
        deployment_id=f"{component}-observation-unconfigured",
        component=component,
        status="unknown",
        phase="observation",
        error=detail,
    ).model_dump(mode="json")


def deployment_status(
    component: Literal["bot", "agent"], status_path: Path
) -> dict:
    """Return deploy-produced evidence, never infer success from service state."""
    try:
        value = json.loads(status_path.read_text(encoding="utf-8"))
    except FileNotFoundError:
        return unknown_deployment_status(
            component, "Deployment status has not been configured yet."
        )
    except (OSError, json.JSONDecodeError):
        return unknown_deployment_status(component, "Deployment status file is unreadable.")
    try:
        record = DeploymentStatusRecord.model_validate(value)
    except ValidationError:
        return unknown_deployment_status(component, "Invalid deployment status data.")

    if record.component != component:
        return unknown_deployment_status(
            component, "Deployment status component does not match its endpoint."
        )
    if record.status == "succeeded":
        if not record.target_revision or not record.running_revision:
            return unknown_deployment_status(
                component, "A successful deployment is missing revision attestation."
            )
        if record.target_revision != record.running_revision:
            return unknown_deployment_status(
                component, "Deployment target and running revisions do not match."
            )
        if record.verified_at is None:
            return unknown_deployment_status(
                component, "A successful deployment is missing its verification time."
            )
        if not record.checks or any(check.status != "passed" for check in record.checks):
            return unknown_deployment_status(
                component, "A successful deployment is missing passing readiness checks."
            )
        age_seconds = (datetime.now(timezone.utc) - record.verified_at).total_seconds()
        if age_seconds > DEPLOYMENT_STATUS_MAX_AGE_SECONDS:
            record.status = "stale"
            record.error = "Deployment verification is older than the freshness window."
    return record.model_dump(mode="json")


def presence_call(action: str, *, request_id: str | None = None,
                  payload: dict | None = None, actor_id: str | None = None) -> dict:
    environment = os.environ.copy()
    environment["PYTHONPATH"] = os.pathsep.join(filter(None, (
        str(BOT_REPO / "src"), environment.get("PYTHONPATH"),
    )))
    try:
        result = subprocess.run(
            [BOT_PYTHON, "-c", "from rio_bot.core.presence import control_main; control_main()"],
            input=json.dumps({"action": action, "request_id": request_id,
                              "payload": payload, "actor_id": actor_id}),
            capture_output=True, cwd=BOT_REPO, env=environment, text=True, timeout=5,
        )
        response = json.loads(result.stdout)
    except (OSError, subprocess.TimeoutExpired, ValueError) as exc:
        raise HTTPException(status_code=503, detail="Bot Presence 서비스에 연결할 수 없습니다.") from exc
    if result.returncode != 0 or not isinstance(response, dict):
        raise HTTPException(status_code=503, detail="Bot Presence 응답이 올바르지 않습니다.")
    if response.get("ok") is not True:
        code = response.get("status_code")
        detail = response.get("detail")
        raise HTTPException(
            status_code=code if code in {404, 409, 422, 503} else 503,
            detail=detail if isinstance(detail, str) and len(detail) <= 300 else "Presence 요청이 실패했습니다.",
        )
    if not isinstance(response.get("presence"), dict):
        raise HTTPException(status_code=503, detail="Bot Presence 응답이 올바르지 않습니다.")
    return response["presence"]


@app.get("/bot/presence")
def bot_presence(request_id: UUID | None = None, authorization: str | None = Header(default=None)):
    verify_token(authorization)
    return presence_call("get", request_id=str(request_id) if request_id else None)


@app.put("/bot/presence")
def set_bot_presence(write: PresenceWrite, authorization: str | None = Header(default=None)):
    verify_token(authorization)
    require_console_admin(write.actor_id)
    result = presence_call(
        "put", request_id=str(write.request_id), actor_id=write.actor_id,
        payload=write.model_dump(exclude={"request_id", "actor_id"}),
    )
    pending = result.get("operation", {}).get("state") in {"queued", "applying"}
    return JSONResponse(result, status_code=202 if pending else 200)


@app.exception_handler(RequestValidationError)
async def hide_settings_request_body(request, error):
    if request.url.path == "/settings/startup":
        return JSONResponse({"detail": "재시동 설정 입력값을 확인해 주세요."}, status_code=422)
    return await request_validation_exception_handler(request, error)


def bot_settings_call(module: Literal["startup_settings", "console_content"], action: str, **arguments) -> dict:
    environment = os.environ.copy()
    environment["PYTHONPATH"] = os.pathsep.join(filter(None, (
        str(BOT_REPO / "src"), environment.get("PYTHONPATH"),
    )))
    try:
        process = subprocess.run(
            [BOT_PYTHON, "-c", f"from rio_bot.core.{module} import control_main; control_main()"],
            input=json.dumps({"action": action, **arguments}),
            capture_output=True, text=True, cwd=BOT_REPO, env=environment, timeout=10,
        )
        payload = json.loads(process.stdout)
        if process.returncode or not isinstance(payload, dict):
            raise ValueError("Invalid settings response")
    except (OSError, subprocess.TimeoutExpired, ValueError) as exc:
        raise HTTPException(status_code=503, detail="재시동 설정 서비스에 연결할 수 없습니다.") from exc
    if payload.get("status_code") in (403, 409, 422) and isinstance(payload.get("detail"), str):
        raise HTTPException(status_code=payload["status_code"], detail=payload["detail"][:300])
    if not isinstance(payload.get("result"), dict):
        raise HTTPException(status_code=503, detail="재시동 설정 응답을 확인할 수 없습니다.")
    return payload["result"]


def startup_settings_call(action: str, **arguments) -> dict:
    return bot_settings_call("startup_settings", action, **arguments)


@app.get("/settings/content/{kind}")
def console_content(
    kind: Literal["instruction", "world_fact", "interpretation"],
    actor_id: str = Header(alias="X-Rio-Actor-Id"),
    authorization: str | None = Header(default=None),
):
    verify_token(authorization)
    require_console_admin(actor_id)
    return bot_settings_call("console_content", "list", kind=kind)


@app.put("/settings/content")
def edit_console_content(write: ConsoleContentWrite, authorization: str | None = Header(default=None)):
    verify_token(authorization)
    require_console_admin(write.actor_id)
    result = bot_settings_call(
        "console_content", write.action, **write.model_dump(exclude={"action", "actor_id"}),
    )
    append_operation({
        "operation_id": str(uuid4()), "kind": f"settings.{write.kind}.{write.action}",
        "actor_kind": "console", "actor_id": write.actor_id, "request_id": str(uuid4()),
        "requested_at": utc_now(), "completed_at": utc_now(), "result": "success",
        "post_check": "healthy", "service_state": "unknown", "error": None,
    })
    return result


def wait_startup_settings(request_id: str, pending: str) -> bool:
    while True:
        operation = startup_settings_call("status")["operation"]
        if operation is None or operation["request_id"] != request_id:
            return False
        if operation["state"] != pending:
            return operation["state"] in {"applied", "recovered"}
        if time.time() >= operation["deadline"]:
            return False
        time.sleep(2)


def restart_for_settings() -> bool:
    try:
        result = subprocess.run(
            ["systemctl", "restart", SERVICE], capture_output=True, text=True, timeout=90,
        )
    except (OSError, subprocess.TimeoutExpired):
        return False
    return result.returncode == 0


def recover_startup_settings(request_id: str):
    if startup_settings_call("fail", request_id=request_id)["recover"]:
        if not restart_for_settings() or not wait_startup_settings(request_id, "recovering"):
            startup_settings_call("recovery_failed", request_id=request_id)


def apply_startup_settings(request_id: str, actor_id: str):
    requested_at = utc_now()
    try:
        applied = restart_for_settings() and wait_startup_settings(request_id, "applying")
        if not applied:
            recover_startup_settings(request_id)
    except HTTPException:
        applied = False
    append_operation({
        "operation_id": str(uuid4()), "kind": "bot.restart",
        "actor_kind": "console", "actor_id": actor_id, "request_id": request_id,
        "requested_at": requested_at, "completed_at": utc_now(),
        "result": "success" if applied else "failure",
        "post_check": "healthy" if applied else "failed",
        "service_state": "active" if applied else "unknown",
        "error": None if applied else "The requested settings revision did not connect to Discord.",
    })


@app.get("/settings/catalog")
def settings_catalog(
    actor_id: str = Header(alias="X-Rio-Actor-Id"), authorization: str | None = Header(default=None),
):
    verify_token(authorization)
    require_console_admin(actor_id)
    return startup_settings_call("catalog", actor_id=actor_id)


@app.post("/settings/startup/preview")
def preview_startup_settings(write: StartupPreview, authorization: str | None = Header(default=None)):
    verify_token(authorization)
    require_console_admin(write.actor_id)
    return startup_settings_call("preview", text=write.text, changes=write.changes)


@app.get("/settings/startup")
def startup_settings(
    background: BackgroundTasks, actor_id: str = Header(alias="X-Rio-Actor-Id"),
    authorization: str | None = Header(default=None),
):
    verify_token(authorization)
    require_console_admin(actor_id)
    snapshot = startup_settings_call("snapshot", actor_id=actor_id)
    operation = snapshot.get("operation")
    if operation and operation["state"] in {"applying", "recovering"} and time.time() >= operation["deadline"]:
        if operation["state"] == "applying":
            background.add_task(recover_startup_settings, operation["request_id"])
        else:
            background.add_task(startup_settings_call, "recovery_failed", request_id=operation["request_id"])
    return snapshot


@app.put("/settings/startup")
def save_startup_settings(
    write: StartupSettingWrite, authorization: str | None = Header(default=None),
):
    verify_token(authorization)
    require_console_admin(write.actor_id)
    result = startup_settings_call(
        "save", changes=write.changes, expected=write.expected.hex if write.expected else None,
        actor_id=write.actor_id, discard=write.discard,
        credentials={provider: value.get_secret_value() if value else None
                     for provider, value in write.credentials.items()},
    )
    append_operation({
        "operation_id": str(uuid4()), "kind": "settings.startup.discard" if write.discard else "settings.startup.save",
        "revision": result.get("saved_revision"),
        "targets": sorted(write.changes.keys()) + [f"{provider}_credential" for provider in sorted(write.credentials)],
        "actor_kind": "console", "actor_id": write.actor_id, "request_id": str(uuid4()),
        "requested_at": utc_now(), "completed_at": utc_now(), "result": "success",
        "post_check": "healthy", "service_state": "unknown", "error": None,
    })
    return result


@app.post("/settings/startup/apply", status_code=202)
def activate_startup_settings(
    write: StartupSettingApply, background: BackgroundTasks,
    authorization: str | None = Header(default=None),
):
    verify_token(authorization)
    require_console_admin(write.actor_id)
    request_id = str(write.request_id)
    result = startup_settings_call("begin", revision=write.revision.hex, request_id=request_id, actor_id=write.actor_id)
    if result["started"]:
        background.add_task(apply_startup_settings, request_id, write.actor_id)
    return result["snapshot"]


def read_runtime_settings() -> dict:
    """Ask the bot package for a read-only, display-safe settings snapshot."""
    script = (
        "import json; "
        "from rio_bot.core.config import Settings; "
        "from rio_bot.core.runtime_settings_snapshot import runtime_settings_snapshot; "
        "print(json.dumps({'settings': runtime_settings_snapshot(Settings.load())}, "
        "ensure_ascii=False))"
    )
    environment = os.environ.copy()
    source_root = str(BOT_REPO / "src")
    existing_pythonpath = environment.get("PYTHONPATH", "")
    environment["PYTHONPATH"] = (
        source_root if not existing_pythonpath else f"{source_root}{os.pathsep}{existing_pythonpath}"
    )
    try:
        result = subprocess.run(
            [BOT_PYTHON, "-c", script],
            capture_output=True,
            cwd=BOT_REPO,
            env=environment,
            text=True,
            timeout=10,
        )
    except (OSError, subprocess.TimeoutExpired) as exc:
        raise HTTPException(status_code=503, detail="Runtime settings are unavailable") from exc
    if result.returncode != 0:
        raise HTTPException(status_code=503, detail="Runtime settings are unavailable")
    try:
        payload = json.loads(result.stdout)
    except json.JSONDecodeError as exc:
        raise HTTPException(status_code=503, detail="Runtime settings are unavailable") from exc
    if not isinstance(payload, dict) or not isinstance(payload.get("settings"), list):
        raise HTTPException(status_code=503, detail="Runtime settings are unavailable")
    return payload


def read_policy_snapshot() -> dict:
    script = (
        "import json; "
        "from rio_bot.core.config import Settings; "
        "from rio_bot.core.runtime_settings_snapshot import policy_snapshot; "
        "print(json.dumps({'policies': policy_snapshot(Settings.load())}, ensure_ascii=False))"
    )
    environment = os.environ.copy()
    source_root = str(BOT_REPO / "src")
    existing_pythonpath = environment.get("PYTHONPATH", "")
    environment["PYTHONPATH"] = source_root if not existing_pythonpath else f"{source_root}{os.pathsep}{existing_pythonpath}"
    try:
        result = subprocess.run([BOT_PYTHON, "-c", script], capture_output=True, cwd=BOT_REPO, env=environment, text=True, timeout=10)
        payload = json.loads(result.stdout)
    except (OSError, subprocess.TimeoutExpired, json.JSONDecodeError) as exc:
        raise HTTPException(status_code=503, detail="Policy settings are unavailable") from exc
    if result.returncode != 0 or not isinstance(payload, dict) or not isinstance(payload.get("policies"), list):
        raise HTTPException(status_code=503, detail="Policy settings are unavailable")
    return payload


def read_runtime_config_audit_events(limit: int) -> dict:
    """Ask the bot package for a content-free, read-only audit snapshot."""
    script = (
        "import json; "
        "from rio_bot.core.config import Settings; "
        "from rio_bot.core.runtime_settings_snapshot import runtime_config_audit_snapshot; "
        f"print(json.dumps({{'events': runtime_config_audit_snapshot(Settings.load(), limit={limit})}}, "
        "ensure_ascii=False))"
    )
    environment = os.environ.copy()
    source_root = str(BOT_REPO / "src")
    existing_pythonpath = environment.get("PYTHONPATH", "")
    environment["PYTHONPATH"] = (
        source_root if not existing_pythonpath else f"{source_root}{os.pathsep}{existing_pythonpath}"
    )
    try:
        result = subprocess.run(
            [BOT_PYTHON, "-c", script],
            capture_output=True,
            cwd=BOT_REPO,
            env=environment,
            text=True,
            timeout=10,
        )
    except (OSError, subprocess.TimeoutExpired) as exc:
        raise HTTPException(status_code=503, detail="Runtime audit is unavailable") from exc
    if result.returncode != 0:
        raise HTTPException(status_code=503, detail="Runtime audit is unavailable")
    try:
        payload = json.loads(result.stdout)
    except json.JSONDecodeError as exc:
        raise HTTPException(status_code=503, detail="Runtime audit is unavailable") from exc
    if not isinstance(payload, dict) or not isinstance(payload.get("events"), list):
        raise HTTPException(status_code=503, detail="Runtime audit is unavailable")
    return payload


def write_runtime_setting(
    *, key: str, value: str | None, actor_id: str, request_id: str
) -> dict:
    """Invoke the Bot-owned write service; values never enter agent logs or audit rows."""
    script = """
import json, sys
from rio_bot.core.config import Settings
from rio_bot.core.store import Store
from rio_bot.core.runtime_config import RUNTIME_SETTING_SPECS, RuntimeConfigAudit, RuntimeSettings, runtime_setting_attr
from rio_bot.core.runtime_settings_service import apply_runtime_setting
base = Settings.load()
store = Store(base.db_path, base.history_turns)
try:
    result = apply_runtime_setting(
        RuntimeSettings(base, store), key=sys.argv[1], value=None if sys.argv[2] == "__RESET__" else sys.argv[2],
        actor_kind="console", actor_id=sys.argv[3], request_id=sys.argv[4],
    )
    print(json.dumps({"ok": True, "setting": result}, ensure_ascii=False))
except ValueError as exc:
    try:
        attr = runtime_setting_attr(sys.argv[1])
        if not any(row["request_id"] == sys.argv[4] for row in settings.audit_rows()):
            settings.record_audit(RuntimeConfigAudit(
                actor_kind="console", actor_id=sys.argv[3],
                action="runtime_config.set" if sys.argv[2] != "__RESET__" else "runtime_config.reset",
                target=RUNTIME_SETTING_SPECS[attr].env_name, outcome="failure", request_id=sys.argv[4],
            ))
    except ValueError:
        pass
    print(json.dumps({"ok": False, "detail": str(exc)}, ensure_ascii=False))
finally:
    store.close()
"""
    environment = os.environ.copy()
    source_root = str(BOT_REPO / "src")
    existing_pythonpath = environment.get("PYTHONPATH", "")
    environment["PYTHONPATH"] = (
        source_root if not existing_pythonpath else f"{source_root}{os.pathsep}{existing_pythonpath}"
    )
    try:
        result = subprocess.run(
            [BOT_PYTHON, "-c", script, key, value if value is not None else "__RESET__", actor_id, request_id],
            capture_output=True, cwd=BOT_REPO, env=environment, text=True, timeout=10,
        )
    except (OSError, subprocess.TimeoutExpired) as exc:
        raise HTTPException(status_code=503, detail="Runtime settings are unavailable") from exc
    try:
        payload = json.loads(result.stdout)
    except json.JSONDecodeError as exc:
        raise HTTPException(status_code=503, detail="Runtime settings are unavailable") from exc
    if result.returncode != 0 or not isinstance(payload, dict):
        raise HTTPException(status_code=503, detail="Runtime settings are unavailable")
    if payload.get("ok") is False:
        detail = payload.get("detail")
        raise HTTPException(
            status_code=400,
            detail=detail if isinstance(detail, str) and len(detail) <= 300 else "Invalid runtime setting",
        )
    if not isinstance(payload.get("setting"), dict):
        raise HTTPException(status_code=503, detail="Runtime settings are unavailable")
    return payload["setting"]


def write_policy_setting(*, policy: str, scope: str, value: str, actor_id: str, request_id: str) -> dict:
    script = """
import json, sys
from rio_bot.core.config import Settings
from rio_bot.core.store import Store
from rio_bot.core.policy_settings_service import set_policy_override
base = Settings.load()
store = Store(base.db_path, base.history_turns)
try:
    result = set_policy_override(store, policy=sys.argv[1], scope=sys.argv[2], value=sys.argv[3], actor_kind='console', actor_id=sys.argv[4], request_id=sys.argv[5])
    print(json.dumps({'ok': True, 'result': result}, ensure_ascii=False))
except ValueError as exc:
    print(json.dumps({'ok': False, 'detail': str(exc)}, ensure_ascii=False))
finally:
    store.close()
"""
    environment = os.environ.copy()
    source_root = str(BOT_REPO / "src")
    environment["PYTHONPATH"] = source_root if not environment.get("PYTHONPATH") else f"{source_root}{os.pathsep}{environment['PYTHONPATH']}"
    try:
        result = subprocess.run([BOT_PYTHON, "-c", script, policy, scope, value, actor_id, request_id], capture_output=True, cwd=BOT_REPO, env=environment, text=True, timeout=10)
        payload = json.loads(result.stdout)
    except (OSError, subprocess.TimeoutExpired, json.JSONDecodeError) as exc:
        raise HTTPException(status_code=503, detail="Policy settings are unavailable") from exc
    if result.returncode != 0 or not isinstance(payload, dict):
        raise HTTPException(status_code=503, detail="Policy settings are unavailable")
    if payload.get("ok") is False:
        raise HTTPException(status_code=400, detail=str(payload.get("detail", "Invalid policy setting"))[:300])
    if not isinstance(payload.get("result"), dict):
        raise HTTPException(status_code=503, detail="Policy settings are unavailable")
    return payload["result"]


def discord_console_role(user_id: str) -> str:
    """Resolve a Discord identity against the Bot's current admin configuration."""
    if not user_id.isdigit() or len(user_id) > 30:
        raise HTTPException(status_code=400, detail="Invalid Discord identity")
    script = """
import json
from importlib.util import find_spec
from pathlib import Path
from rio_bot.core.config import Settings

settings = Settings.load()
if find_spec("rio_bot.core.startup_settings") and Path(settings.db_path).is_file():
    from rio_bot.core.startup_settings import StartupSettings
    ids = StartupSettings(settings).admin_ids()
else:
    ids = settings.bot_admin_ids
print(json.dumps({"bot_admin_ids": [str(item) for item in ids]}))
"""
    environment = os.environ.copy()
    source_root = str(BOT_REPO / "src")
    existing_pythonpath = environment.get("PYTHONPATH", "")
    environment["PYTHONPATH"] = (
        source_root if not existing_pythonpath else f"{source_root}{os.pathsep}{existing_pythonpath}"
    )
    try:
        result = subprocess.run(
            [BOT_PYTHON, "-c", script],
            capture_output=True,
            cwd=BOT_REPO,
            env=environment,
            text=True,
            timeout=10,
        )
    except (OSError, subprocess.TimeoutExpired) as exc:
        raise HTTPException(status_code=503, detail="Authorization is unavailable") from exc
    if result.returncode != 0:
        raise HTTPException(status_code=503, detail="Authorization is unavailable")
    try:
        payload = json.loads(result.stdout)
    except json.JSONDecodeError as exc:
        raise HTTPException(status_code=503, detail="Authorization is unavailable") from exc
    admin_ids = payload.get("bot_admin_ids") if isinstance(payload, dict) else None
    if not isinstance(admin_ids, list) or not all(isinstance(item, str) for item in admin_ids):
        raise HTTPException(status_code=503, detail="Authorization is unavailable")
    return "admin" if user_id in admin_ids else "viewer"


@app.get("/health")
def health(authorization: str | None = Header(default=None)):
    verify_token(authorization)

    return {
        "ok": True
    }


@app.get("/status")
def status(authorization: str | None = Header(default=None)):
    verify_token(authorization)

    active = run(["systemctl", "is-active", SERVICE])

    show = run([
        "systemctl",
        "show",
        SERVICE,
        "--property=MainPID"
    ])

    values = {}

    for line in show.stdout.strip().splitlines():
        if "=" in line:
            key, value = line.split("=", 1)
            values[key] = value

    pid = int(values.get("MainPID", "0") or 0)

    memory_mb = None
    cpu_percent = None
    uptime_seconds = None

    if pid > 0:
        try:
            process = psutil.Process(pid)

            memory_mb = round(
                process.memory_info().rss / 1024 / 1024,
                1
            )

            cpu_percent = round(
                process.cpu_percent(interval=0.1),
                1
            )

            uptime_seconds = int(
                time.time() - process.create_time()
            )

        except psutil.Error:
            pass

    return {
        "service": SERVICE,
        "online": active.stdout.strip() == "active",
        "pid": pid,
        "memory_mb": memory_mb,
        "cpu_percent": cpu_percent,
        "uptime_seconds": uptime_seconds,
        "runtime": read_status(),
    }


@app.get("/settings/runtime")
def runtime_settings(authorization: str | None = Header(default=None)):
    verify_token(authorization)
    return read_runtime_settings()


@app.get("/settings/policies")
def policies(authorization: str | None = Header(default=None)):
    verify_token(authorization)
    return read_policy_snapshot()


@app.put("/settings/policies/{policy}/{scope:path}")
def set_policy_setting(policy: str, scope: str, write: PolicyWrite, authorization: str | None = Header(default=None)):
    verify_token(authorization)
    require_console_admin(write.actor_id)
    return write_policy_setting(policy=policy, scope=scope, value=write.value, actor_id=write.actor_id, request_id=str(write.request_id))


def require_console_admin(actor_id: str) -> None:
    if discord_console_role(actor_id) != "admin":
        raise HTTPException(status_code=403, detail="Discord bot administrator access is required")


@app.put("/settings/runtime/{key}")
def set_runtime_setting(
    key: str, write: RuntimeSettingWrite, authorization: str | None = Header(default=None)
):
    verify_token(authorization)
    require_console_admin(write.actor_id)
    return write_runtime_setting(
        key=key, value=write.value, actor_id=write.actor_id, request_id=str(write.request_id)
    )


@app.delete("/settings/runtime/{key}")
def reset_runtime_setting(
    key: str, reset: RuntimeSettingReset, authorization: str | None = Header(default=None)
):
    verify_token(authorization)
    require_console_admin(reset.actor_id)
    return write_runtime_setting(
        key=key, value=None, actor_id=reset.actor_id, request_id=str(reset.request_id)
    )


@app.post("/auth/discord-user")
def authorize_discord_user(
    identity: DiscordIdentity, authorization: str | None = Header(default=None)
):
    verify_token(authorization)
    if not identity.user_id.isdigit() or len(identity.user_id) > 30:
        raise HTTPException(status_code=400, detail="Invalid Discord identity")
    return {"id": identity.user_id, "role": discord_console_role(identity.user_id)}


@app.get("/settings/audit-events")
def runtime_config_audit_events(
    limit: int = Query(default=50, ge=1, le=100),
    authorization: str | None = Header(default=None),
):
    verify_token(authorization)
    return read_runtime_config_audit_events(limit)


@app.get("/logs")
def logs(
    lines: int = 100,
    authorization: str | None = Header(default=None)
):
    verify_token(authorization)

    lines = max(1, min(lines, 500))

    result = run([
        "journalctl",
        "-u",
        SERVICE,
        "-n",
        str(lines),
        "--no-pager",
        "-o",
        "short-iso"
    ])

    return {
        "logs": result.stdout.splitlines()
    }


@app.get("/events")
def events(
    lines: int = 100,
    authorization: str | None = Header(default=None),
):
    verify_token(authorization)
    return {"events": read_events(max(1, min(lines, 500)))}


@app.get("/traces")
def trace_list(
    from_: datetime | None = Query(default=None, alias="from"),
    to: datetime | None = Query(default=None),
    limit: int = Query(default=50, ge=1, le=100),
    cursor: str | None = Query(default=None),
    authorization: str | None = Header(default=None),
):
    verify_token(authorization)
    validate_period(from_, to)
    retained = read_retained(TELEMETRY_DB_PATH, "traces", start=from_, end=to,
                             after=parse_cursor(cursor), limit=limit)
    if retained is not None:
        records = [safe_trace(row) for row in retained["rows"]]
        page = records[:limit]
        more = len(records) > limit or retained["coverage"]["truncated"]
        return {"source": retained["source"], "source_status": retained["source"]["status"],
                "coverage": retained["coverage"], "traces": page,
                "next_cursor": encode_cursor(page[-1]) if more and page else None}
    rows, source, next_cursor = traces(None, limit, from_, to, cursor)
    return {"source": source_freshness(EVENT_LOG_PATH), "source_status": source,
            "traces": rows, "next_cursor": next_cursor, "coverage": legacy_coverage("traces")}


@app.get("/traces/{turn_id}")
def trace_detail(turn_id: UUID, authorization: str | None = Header(default=None)):
    verify_token(authorization)
    retained = read_retained(TELEMETRY_DB_PATH, "traces", turn_id=str(turn_id), limit=100)
    if retained is not None:
        if retained["source"]["status"] == "UNAVAILABLE":
            raise HTTPException(status_code=503, detail="Retained trace source unavailable")
        records = [safe_trace(row) for row in retained["rows"]]
        if not records:
            raise HTTPException(status_code=404, detail="Trace not found in retained period")
        retained["coverage"]["truncated"] |= len(records) > 100
        return {"source": retained["source"], "source_status": retained["source"]["status"],
                "trace": records[:100], "coverage": retained["coverage"]}
    rows, source, _ = traces(str(turn_id), 100)
    if not rows and source == "UNAVAILABLE":
        raise HTTPException(status_code=503, detail="Trace source is unavailable")
    if not rows:
        raise HTTPException(status_code=404, detail="Trace not found")
    return {"source": source_freshness(EVENT_LOG_PATH), "source_status": source, "trace": rows, "coverage": legacy_coverage("traces")}


@app.get("/analytics/usage")
def analytics_usage(
    from_: datetime | None = Query(default=None, alias="from"),
    to: datetime | None = Query(default=None),
    limit: int = Query(default=100, ge=1, le=500),
    group_by: Literal["provider", "model"] = "provider",
    authorization: str | None = Header(default=None),
):
    verify_token(authorization)
    validate_period(from_, to, days=90)
    retained = read_retained(TELEMETRY_DB_PATH, "usage", start=from_, end=to)
    if retained is not None:
        groups = aggregate_usage(retained["rows"], group_by)
        retained["coverage"]["truncated"] |= len(groups) > limit
        return {"source": retained["source"], "source_status": retained["source"]["status"],
                "coverage": retained["coverage"], "group_by": group_by, "groups": groups[:limit]}
    rows, source = usage_analytics(limit, group_by, from_, to)
    return {"source": source_freshness(USAGE_LOG_PATH), "source_status": source,
            "group_by": group_by, "groups": rows, "coverage": legacy_coverage("usage")}


@app.get("/memory")
def memory_list(
    limit: int = Query(default=50, ge=1, le=100),
    scope: Literal["channel", "owner_private"] | None = None,
    cursor: int | None = Query(default=None, ge=1),
    owner_id: str | None = Query(default=None, pattern=r"^[0-9]{1,30}$"),
    authorization: str | None = Header(default=None),
):
    verify_token(authorization)
    rows, source, next_cursor = read_memory_metadata(limit, scope, cursor, owner_id)
    return {"source": source_freshness(BOT_DB_PATH), "source_status": source,
            "memory": rows, "next_cursor": next_cursor}


@app.get("/memory/evaluation")
def memory_evaluation(authorization: str | None = Header(default=None)):
    verify_token(authorization)
    environment = os.environ.copy()
    environment["PYTHONPATH"] = os.pathsep.join(filter(None, (
        str(BOT_REPO / "src"), environment.get("PYTHONPATH"),
    )))
    try:
        result = subprocess.run(
            [BOT_PYTHON, "-m", "rio_bot.tooling.memory_evaluation", "--db", str(BOT_DB_PATH)],
            capture_output=True, cwd=BOT_REPO, env=environment, text=True, timeout=5,
        )
        if result.returncode != 0:
            raise ValueError("Evaluation tool failed")
        report = MemoryEvaluationReport.model_validate_json(result.stdout)
    except (OSError, subprocess.TimeoutExpired, ValueError, ValidationError) as exc:
        raise HTTPException(status_code=503, detail="Memory 평가 정보를 조회할 수 없습니다.") from exc
    return {"evaluation": report.model_dump(mode="json"),
            "source": source_freshness(BOT_DB_PATH), "checked_at": utc_now()}


@app.get("/memory/{item_id}")
def memory_detail(
    item_id: int,
    include_content: bool = False,
    actor_id: str | None = Header(default=None, alias="X-Rio-Actor-Id"),
    actor_timestamp: str | None = Header(default=None, alias="X-Rio-Actor-Timestamp"),
    actor_signature: str | None = Header(default=None, alias="X-Rio-Actor-Signature"),
    authorization: str | None = Header(default=None),
):
    verify_token(authorization)
    verified_actor = require_signed_console_admin(actor_id, actor_timestamp, actor_signature)
    reader = read_memory_item_content if include_content else read_memory_item_metadata
    item, source = reader(item_id)
    if source == "UNAVAILABLE":
        raise HTTPException(status_code=503, detail="Memory source is unavailable")
    if item is None:
        raise HTTPException(status_code=404, detail="Memory item not found")
    append_memory_audit({
        "at": utc_now(), "kind": "memory.content.read" if include_content else "memory.metadata.read", "actor_kind": "console",
        "actor_id": verified_actor, "item_id": item_id, "outcome": "success",
    })
    return JSONResponse(
        {"source": source_freshness(BOT_DB_PATH), "source_status": source, "memory": item},
        headers={"Cache-Control": "no-store", "Pragma": "no-cache"},
    )


@app.get("/data-sources")
def data_sources(authorization: str | None = Header(default=None)):
    verify_token(authorization)
    _, events_status = read_jsonl(EVENT_LOG_PATH, 1)
    _, usage_status = read_jsonl(USAGE_LOG_PATH, 1)
    _, memory_status, _ = read_memory_metadata(1)
    return {"sources": {
        "events": source_freshness(EVENT_LOG_PATH), "usage": source_freshness(USAGE_LOG_PATH),
        "memory": source_freshness(BOT_DB_PATH),
    }, "source_status": {"events": events_status, "usage": usage_status, "memory": memory_status}}


@app.get("/deployments")
def deployments(authorization: str | None = Header(default=None)):
    verify_token(authorization)
    return {
        "checked_at": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
        "deployments": [
            deployment_status("bot", BOT_DEPLOY_STATUS_PATH),
            deployment_status("agent", AGENT_DEPLOY_STATUS_PATH),
        ],
    }


@app.get("/operations")
def operations(
    limit: int = Query(default=50, ge=1, le=100),
    authorization: str | None = Header(default=None),
):
    verify_token(authorization)
    return {"operations": read_operations(limit)}


def bot_control(
    action: Literal["start", "stop", "restart"], request: BotControlRequest
) -> dict:
    require_console_admin(request.actor_id)
    requested_at = utc_now()
    result = run(["systemctl", action, SERVICE])
    post_check = run(["systemctl", "is-active", SERVICE]).stdout.strip()
    expected_state = "inactive" if action == "stop" else "active"
    succeeded = result.returncode == 0 and post_check == expected_state
    completed_at = utc_now()
    operation = {
        "operation_id": str(uuid4()),
        "kind": f"bot.{action}",
        "actor_kind": "console",
        "actor_id": request.actor_id,
        "request_id": str(request.request_id),
        "requested_at": requested_at,
        "completed_at": completed_at,
        "result": "success" if succeeded else "failure",
        "post_check": "healthy" if succeeded else "failed",
        "service_state": post_check or "unknown",
        "error": None if succeeded else "Bot control command or post-check failed.",
    }
    append_operation(operation)
    if not succeeded:
        raise HTTPException(status_code=502, detail="Bot control command or post-check failed")
    return operation


@app.post("/bot/start")
def bot_start(
    request: BotControlRequest, authorization: str | None = Header(default=None)
):
    verify_token(authorization)
    return bot_control("start", request)


@app.post("/bot/stop")
def bot_stop(
    request: BotControlRequest, authorization: str | None = Header(default=None)
):
    verify_token(authorization)
    return bot_control("stop", request)



@app.post("/bot/restart")
def bot_restart(
    request: BotControlRequest, authorization: str | None = Header(default=None)
):
    verify_token(authorization)
    return bot_control("restart", request)

@app.get("/logs/stream")
async def logs_stream(authorization: str | None = Header(default=None)):
    verify_token(authorization)

    async def event_generator():
        process = await asyncio.create_subprocess_exec(
            "journalctl",
            "-u", SERVICE,
            "-f",
            "-n", "20",
            "-o", "short-iso",
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )

        try:
            while True:
                line = await process.stdout.readline()

                if not line:
                    break

                text = line.decode(errors="replace").rstrip()
                yield f"data: {text}\n\n"

        finally:
            if process.returncode is None:
                process.terminate()

    return StreamingResponse(
        event_generator(),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "X-Accel-Buffering": "no",
        },
    )
