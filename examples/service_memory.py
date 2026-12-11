"""Wire validation for the service's member- and runtime-scoped memory API."""

from datetime import datetime
import re
from urllib.parse import parse_qsl


MAX_MEMORY_REQUEST = 128 * 1024
MAX_QUERY_BYTES = 1024
MAX_KEY_BYTES = MAX_CATEGORY_BYTES = 256
MAX_CONTENT_BYTES = 16 * 1024
MAX_RECALL = 100
DATE = re.compile(r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(?:\.[0-9]{1,9})?(?:Z|[+-][0-9]{2}:[0-9]{2})")
ENTRY_FIELDS = {"key", "content", "category", "createdAt", "updatedAt"}


def bounded_text(value, maximum):
    if not isinstance(value, str) or len(value.encode("utf-8")) > maximum:
        raise ValueError("Invalid memory text.")
    return value


def memory_key(value):
    key = bounded_text(value, MAX_KEY_BYTES)
    if not key or key.startswith("p|"):
        raise ValueError("Invalid memory key.")
    return key


def recall_parameters(query):
    if not query.isascii() or len(query) > 3 * MAX_QUERY_BYTES + 64 or re.search(r"%(?![0-9a-fA-F]{2})", query):
        raise ValueError("Invalid memory query.")
    pairs = parse_qsl(query, keep_blank_values=True, strict_parsing=True, errors="strict", max_num_fields=2)
    fields = dict(pairs)
    if len(fields) != len(pairs):
        raise ValueError("Duplicate memory query parameter.")
    if fields.keys() == {"key"}:
        return {"key": memory_key(fields["key"])}
    limit = fields.get("limit", "5")
    if fields.keys() - {"query", "limit"} or not re.fullmatch(r"[0-9]{1,3}", limit) or int(limit) > MAX_RECALL:
        raise ValueError("Invalid memory recall parameters.")
    return {"query": bounded_text(fields.get("query", ""), MAX_QUERY_BYTES), "limit": int(limit)}


def write_fields(method, value):
    if not isinstance(value, dict):
        raise ValueError("Invalid memory write.")
    if method == "DELETE":
        if value.keys() != {"key"}:
            raise ValueError("Delete requires a memory key.")
        return {"key": memory_key(value["key"])}
    if value.keys() not in ({"key", "content"}, {"key", "content", "category"}):
        raise ValueError("Upsert requires a key and content, with an optional category.")
    return {
        "key": memory_key(value["key"]),
        "content": bounded_text(value["content"], MAX_CONTENT_BYTES),
        "category": bounded_text(value.get("category", "core"), MAX_CATEGORY_BYTES),
    }


def entry(value):
    if not isinstance(value, dict) or value.keys() != ENTRY_FIELDS:
        raise ValueError("Invalid stored memory entry.")
    memory_key(value["key"])
    bounded_text(value["content"], MAX_CONTENT_BYTES)
    bounded_text(value["category"], MAX_CATEGORY_BYTES)
    for name in ("createdAt", "updatedAt"):
        timestamp = value[name]
        if not isinstance(timestamp, str) or not DATE.fullmatch(timestamp):
            raise ValueError("Invalid stored memory timestamp.")
        datetime.fromisoformat(timestamp)
    return value


def recall_response(value, parameters):
    if not isinstance(value, dict) or value.keys() != {"memories"} or not isinstance(value["memories"], list):
        raise ValueError("Invalid memory recall response.")
    rows = value["memories"]
    if len(rows) > parameters.get("limit", 1):
        raise ValueError("Too many memory rows.")
    keys = [entry(row)["key"] for row in rows]
    if len(set(keys)) != len(keys) or ("key" in parameters and keys and keys[0] != parameters["key"]):
        raise ValueError("Unexpected memory key.")
    return value
