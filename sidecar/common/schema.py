"""Key schema for every sidecar table. The CDK stack and the unit tests both build tables from this."""

# name: (partition key, sort key or None, [(index name, index partition key, index sort key or None)])
TABLES = {
    "versions": ("record_id", "sk", [("by_namespace", "namespace", "event_time")]),
    "links": ("from_record", "to_record", [("by_to", "to_record", None)]),
    "write_log": ("actor_id", "sk", []),
    "retrieval_log": ("record_id", "sk", [("by_session", "session_id", "sk")]),
    "signals": ("subject", "sk", []),
    "screening": ("record_id", None, []),
    "actions": ("action_key", None, []),
}


def env_var(table: str) -> str:
    """Environment variable that holds a table's physical name."""
    return f"TABLE_{table.upper()}"
