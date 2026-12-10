"""Sidecar intents (rule R4).

Before the sidecar deletes or creates a memory record, it writes an intent to the `actions` table.
Consumers of the stream use intents to tell the sidecar's own writes apart from AgentCore's.
"""
import hashlib
import unicodedata


def text_hash(text: str) -> str:
    normalized = " ".join(unicodedata.normalize("NFKC", text or "").split()).lower()
    return hashlib.sha256(normalized.encode()).hexdigest()[:32]


def delete_key(record_id: str) -> str:
    return f"delete#{record_id}"


def create_key(namespace: str, text: str) -> str:
    return f"create#{namespace}#{text_hash(text)}"


def repair_key(superseded_id: str) -> str:
    return f"repair#{superseded_id}"


def exists(actions_table, key: str) -> bool:
    return "Item" in actions_table.get_item(Key={"action_key": key}, ConsistentRead=True)
