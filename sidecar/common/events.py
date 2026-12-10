"""Parse AgentCore Memory record stream events delivered through Kinesis."""
import base64
import json
from dataclasses import dataclass, field
from datetime import UTC, datetime

CREATED, UPDATED, DELETED = "MemoryRecordCreated", "MemoryRecordUpdated", "MemoryRecordDeleted"
RECORD_EVENTS = {CREATED, UPDATED, DELETED}
SYSTEM_PREFIX = "x-amz-agentcore-memory-"


@dataclass
class RecordEvent:
    event_type: str
    event_time: str            # normalized ISO 8601, microseconds, UTC, sortable as a string
    memory_id: str
    record_id: str
    namespace: str | None = None
    strategy_id: str | None = None
    text: str | None = None
    metadata: dict = field(default_factory=dict)  # custom keys only, as plain strings

    @property
    def actor_id(self) -> str | None:
        return actor_from_namespace(self.namespace)


def normalize_time(value: str) -> str:
    """Stream times carry up to 9 fractional digits. Truncate to microseconds so strings sort correctly."""
    text = value.rstrip("Z")
    if "." in text:
        whole, frac = text.split(".", 1)
        text = f"{whole}.{(frac + '000000')[:6]}"
    parsed = datetime.fromisoformat(text).replace(tzinfo=UTC)
    return parsed.strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def to_datetime(normalized: str) -> datetime:
    return datetime.strptime(normalized, "%Y-%m-%dT%H:%M:%S.%fZ").replace(tzinfo=UTC)


def actor_from_namespace(namespace: str | None) -> str | None:
    """'/facts/user-a/' -> 'user-a'."""
    if not namespace:
        return None
    parts = [p for p in namespace.split("/") if p]
    return parts[1] if len(parts) >= 2 else None


def custom_metadata(raw: dict | None) -> dict:
    out = {}
    for key, value in (raw or {}).items():
        if key.startswith(SYSTEM_PREFIX):
            continue
        out[key] = value.get("stringValue") if isinstance(value, dict) else value
    return out


def parse(payload: dict) -> RecordEvent | None:
    """Return a RecordEvent for record lifecycle events, or None for others (for example StreamingEnabled)."""
    e = payload.get("memoryStreamEvent", payload)
    if e.get("eventType") not in RECORD_EVENTS:
        return None
    return RecordEvent(
        event_type=e["eventType"],
        event_time=normalize_time(e["eventTime"]),
        memory_id=e["memoryId"],
        record_id=e["memoryRecordId"],
        namespace=(e.get("namespaces") or [None])[0],
        strategy_id=e.get("memoryStrategyId"),
        text=e.get("memoryRecordText"),
        metadata=custom_metadata(e.get("metadata")),
    )


def from_kinesis(record: dict) -> RecordEvent | None:
    return parse(json.loads(base64.b64decode(record["kinesis"]["data"])))
