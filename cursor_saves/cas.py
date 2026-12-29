"""Protobuf CAS helpers for Cursor agentKv blob closures."""

from __future__ import annotations

import base64
from collections import deque
from dataclasses import dataclass
from typing import Callable, Optional


BLOB_REFERENCE_METADATA_BY_MESSAGE_ID: dict[str, dict[int, str]] = {
    "ConversationStateStructure": {
        1: "json",
        3: "TodoItem",
        6: "ConversationSummary",
        7: "ConversationPlan",
        8: "ConversationTurnStructure",
        11: "ConversationSummaryArchive",
        12: "FileStateStructure",
        13: "ConversationSummaryArchive",
        31: "SubagentPersistedState",
    },
    "ConversationTurnStructure": {
        1: "AgentConversationTurnStructure",
        2: "ShellConversationTurnStructure",
    },
    "AgentConversationTurnStructure": {
        1: "UserMessage",
        2: "ConversationStep",
    },
    "ShellConversationTurnStructure": {
        1: "opaque",
        2: "opaque",
    },
    "UserMessage": {
        10: "ConversationStateStructure",
        18: "string",
        19: "string",
    },
    "ConversationSummaryArchive": {
        1: "json",
        4: "json",
    },
    "FileStateStructure": {
        1: "string",
        2: "string",
    },
    "RequestContextPartReferences": {
        1: "opaque",
        3: "opaque",
        5: "opaque",
        7: "opaque",
    },
    "ExtraContextEntry": {
        2: "string",
    },
    "InvocationContext": {
        10: "InvocationContext",
    },
    "ReadSuccess": {
        7: "bytes",
    },
    "ReadToolSuccess": {
        9: "bytes",
        10: "string",
    },
    "SelectedDocument": {
        1: "bytes",
    },
    "SelectedImage": {
        1: "bytes",
    },
    "SelectedVideo": {
        1: "bytes",
    },
    "SelectedDocument.BlobIdWithData": {
        1: "bytes",
    },
    "SelectedImage.BlobIdWithData": {
        1: "bytes",
    },
    "SelectedVideo.BlobIdWithData": {
        1: "bytes",
    },
    "SelectedExternalLink": {
        6: "string",
    },
    "SelectedGitPRDiffSelection": {
        6: "SelectedGitPRDiffSelection",
    },
    "SelectedPullRequest": {
        7: "SelectedPullRequest",
    },
    "TruncatedToolCall": {
        1: "ConversationStep",
    },
    "ConversationStep": {},
    "TodoItem": {},
    "ConversationSummary": {},
    "ConversationPlan": {},
    "SubagentPersistedState": {},
}

_LEAF_TYPES = frozenset({"string", "bytes"})
_BLOB_LEAF_TYPES = frozenset({"json", "opaque"})
_MESSAGE_TYPES = frozenset(BLOB_REFERENCE_METADATA_BY_MESSAGE_ID)


def _read_varint(buf: bytes, offset: int) -> tuple[int, int]:
    result = 0
    shift = 0
    while offset < len(buf):
        byte = buf[offset]
        result |= (byte & 0x7F) << shift
        offset += 1
        if (byte & 0x80) == 0:
            return result, offset
        shift += 7
        if shift > 70:
            raise ValueError("varint too long")
    raise ValueError("truncated varint")


def _parse_protobuf_fields(buf: bytes) -> list[tuple[int, int, bytes | int]]:
    """Parse protobuf fields from ``buf``.

    Returns ``(field_number, wire_type, value)`` tuples. Length-delimited and
    fixed-width values are returned as ``bytes``; varints as ``int``.
    Raises ``ValueError`` on malformed or non-protobuf bytes.
    """
    if not isinstance(buf, (bytes, bytearray)):
        raise ValueError("protobuf buffer must be bytes")
    fields: list[tuple[int, int, bytes | int]] = []
    offset = 0
    end = len(buf)
    while offset < end:
        tag, offset = _read_varint(buf, offset)
        field_no = tag >> 3
        wire_type = tag & 0x07
        if field_no <= 0:
            raise ValueError("invalid protobuf field number")
        if wire_type == 0:
            value, offset = _read_varint(buf, offset)
            fields.append((field_no, wire_type, value))
        elif wire_type == 1:
            if offset + 8 > end:
                raise ValueError("truncated fixed64 field")
            fields.append((field_no, wire_type, bytes(buf[offset : offset + 8])))
            offset += 8
        elif wire_type == 2:
            length, offset = _read_varint(buf, offset)
            if length < 0 or offset + length > end:
                raise ValueError("truncated length-delimited field")
            fields.append((field_no, wire_type, bytes(buf[offset : offset + length])))
            offset += length
        elif wire_type == 5:
            if offset + 4 > end:
                raise ValueError("truncated fixed32 field")
            fields.append((field_no, wire_type, bytes(buf[offset : offset + 4])))
            offset += 4
        else:
            raise ValueError(f"unsupported protobuf wire type {wire_type}")
    return fields


def decode_conversation_state(conv_data: dict) -> Optional[bytes]:
    """Decode ``composerData.conversationState`` protobuf bytes, or None."""
    if not isinstance(conv_data, dict):
        return None
    cs = conv_data.get("conversationState", "")
    if not cs or not isinstance(cs, str) or not cs.startswith("~") or len(cs) < 10:
        return None
    try:
        return base64.b64decode(cs[1:])
    except Exception:
        return None


def extract_top_level_blob_ids(cs_bytes: bytes) -> set[str]:
    """Collect 32-byte wire-type-2 blob IDs from top-level conversation state."""
    blob_ids: set[str] = set()
    try:
        fields = _parse_protobuf_fields(cs_bytes)
    except ValueError:
        return blob_ids
    for _field_no, wire_type, value in fields:
        if wire_type == 2 and isinstance(value, (bytes, bytearray)) and len(value) == 32:
            blob_ids.add(bytes(value).hex())
    return blob_ids


def _cached_get_blob(
    get_blob: Callable[[str], Optional[bytes]],
    cache: dict[str, Optional[bytes]],
    blob_id: str,
) -> Optional[bytes]:
    if blob_id not in cache:
        try:
            cache[blob_id] = get_blob(blob_id)
        except Exception:
            cache[blob_id] = None
    return cache[blob_id]


def extract_recursive_agent_blobs(
    conv_data: dict,
    get_blob: Callable[[str], Optional[bytes]],
    *,
    max_depth: int = 32,
    max_blobs: int = 20000,
) -> dict[str, bytes]:
    """Return the recursive agentKv blob closure reachable from conversationState."""
    cs_bytes = decode_conversation_state(conv_data)
    if cs_bytes is None:
        return {}

    result: dict[str, bytes] = {}
    cache: dict[str, Optional[bytes]] = {}
    visited_nodes: set[tuple[bytes, int]] = set()
    work: deque[tuple[bytes, int]] = deque([(cs_bytes, 0)])

    while work:
        buf, depth = work.popleft()
        node_key = (buf, depth)
        if node_key in visited_nodes:
            continue
        visited_nodes.add(node_key)
        try:
            fields = _parse_protobuf_fields(buf)
        except ValueError:
            continue
        for _field_no, wire_type, value in fields:
            if wire_type != 2 or not isinstance(value, (bytes, bytearray)):
                continue
            payload = bytes(value)
            if len(payload) == 32:
                blob_id = payload.hex()
                blob = _cached_get_blob(get_blob, cache, blob_id)
                if blob is None or blob_id in result:
                    continue
                if len(result) >= max_blobs:
                    return result
                result[blob_id] = blob
                work.append((blob, 0))
            elif payload:
                next_depth = depth + 1
                if next_depth > max_depth:
                    continue
                work.append((payload, next_depth))

    return result


def extract_recursive_blob_candidates(
    conv_data: dict,
    *,
    max_depth: int = 32,
) -> set[str]:
    """Collect nested 32-byte blob ID candidates from conversationState itself."""
    cs_bytes = decode_conversation_state(conv_data)
    if cs_bytes is None:
        return set()
    found: set[str] = set()
    visited: set[bytes] = set()

    def _walk(buf: bytes, depth: int) -> None:
        if depth > max_depth or buf in visited:
            return
        visited.add(buf)
        try:
            fields = _parse_protobuf_fields(buf)
        except ValueError:
            return
        for _field_no, wire_type, value in fields:
            if wire_type != 2 or not isinstance(value, (bytes, bytearray)):
                continue
            payload = bytes(value)
            if len(payload) == 32:
                found.add(payload.hex())
            elif payload:
                _walk(payload, depth + 1)

    _walk(cs_bytes, 0)
    return found


@dataclass(frozen=True)
class BlobClosureStatus:
    has_conversation_state: bool
    reachable: int
    present: int
    missing: int
    missing_ids: tuple[str, ...]
    lacks_prompt: bool
    lacks_turn_or_user: bool
    is_complete: bool
    truncated: bool = False


def check_blob_closure_complete(
    conv_data: dict,
    get_blob: Callable[[str], Optional[bytes]],
    *,
    max_depth: int = 32,
    max_blobs: int = 20000,
) -> BlobClosureStatus:
    """Verify typed ConversationStateStructure blob-closure completeness."""
    cs_bytes = decode_conversation_state(conv_data)
    if cs_bytes is None:
        return BlobClosureStatus(
            has_conversation_state=False,
            reachable=0,
            present=0,
            missing=0,
            missing_ids=(),
            lacks_prompt=False,
            lacks_turn_or_user=False,
            is_complete=False,
            truncated=False,
        )

    cache: dict[str, Optional[bytes]] = {}
    reachable: set[str] = set()
    present: set[str] = set()
    missing: set[str] = set()
    lacks_prompt = False
    lacks_turn_or_user = False
    truncated = False
    visited: set[tuple[str, bytes, int]] = set()
    work: deque[tuple[str, bytes, str, int]] = deque(
        [("typed", cs_bytes, "ConversationStateStructure", 0)]
    )

    def _mark_ref(blob_id: str, blob: Optional[bytes]) -> bool:
        nonlocal truncated
        if blob_id not in reachable and len(reachable) >= max_blobs:
            truncated = True
            return False
        reachable.add(blob_id)
        if blob is None:
            missing.add(blob_id)
        else:
            present.add(blob_id)
        return True

    def _enqueue_inline(kind: str, buf: bytes, type_name: str, depth: int) -> None:
        nonlocal truncated
        next_depth = depth + 1
        if next_depth > max_depth:
            truncated = True
            return
        work.append((kind, buf, type_name, next_depth))

    def _follow_blob(blob_id: str, type_name: str) -> Optional[bytes]:
        blob = _cached_get_blob(get_blob, cache, blob_id)
        if not _mark_ref(blob_id, blob):
            return blob
        if blob is not None:
            work.append(("typed", blob, type_name, 0))
        return blob

    while work:
        kind, buf, type_name, depth = work.popleft()
        if kind == "typed" and type_name == "ConversationStep":
            kind = "step"
        key = (kind if kind != "typed" else type_name, buf, depth)
        if key in visited:
            continue
        visited.add(key)

        if kind == "step":
            try:
                fields = _parse_protobuf_fields(buf)
            except ValueError:
                continue
            for field_no, wire_type, value in fields:
                if wire_type != 2 or not isinstance(value, (bytes, bytearray)):
                    continue
                payload = bytes(value)
                if not payload:
                    continue
                if field_no == 2:
                    try:
                        tool_fields = _parse_protobuf_fields(payload)
                    except ValueError:
                        _enqueue_inline("unknown", payload, "", depth)
                        continue
                    next_depth = depth + 1
                    if next_depth > max_depth:
                        truncated = True
                        continue
                    for tc_field_no, tc_wire_type, tc_value in tool_fields:
                        if tc_wire_type != 2 or not isinstance(tc_value, (bytes, bytearray)):
                            continue
                        tc_payload = bytes(tc_value)
                        if not tc_payload:
                            continue
                        if tc_field_no == 34:
                            work.append(("typed", tc_payload, "TruncatedToolCall", next_depth))
                        else:
                            work.append(("unknown", tc_payload, "", next_depth))
                    continue
                _enqueue_inline("unknown", payload, "", depth)
            continue

        if kind == "unknown":
            try:
                fields = _parse_protobuf_fields(buf)
            except ValueError:
                continue
            for _field_no, wire_type, value in fields:
                if wire_type != 2 or not isinstance(value, (bytes, bytearray)):
                    continue
                payload = bytes(value)
                if len(payload) == 32:
                    blob_id = payload.hex()
                    blob = _cached_get_blob(get_blob, cache, blob_id)
                    if blob is None:
                        continue
                    if not _mark_ref(blob_id, blob):
                        continue
                    work.append(("unknown", blob, "", 0))
                elif payload:
                    _enqueue_inline("unknown", payload, "", depth)
            continue

        schema = BLOB_REFERENCE_METADATA_BY_MESSAGE_ID.get(type_name)
        if schema is None or not schema:
            work.append(("unknown", buf, "", depth))
            continue
        try:
            fields = _parse_protobuf_fields(buf)
        except ValueError:
            continue
        for field_no, wire_type, value in fields:
            if wire_type != 2 or not isinstance(value, (bytes, bytearray)):
                continue
            nested_type = schema.get(field_no)
            if nested_type is None:
                continue
            payload = bytes(value)
            if len(payload) == 32 and (
                nested_type in _LEAF_TYPES
                or nested_type in _BLOB_LEAF_TYPES
                or nested_type in _MESSAGE_TYPES
            ):
                blob_id = payload.hex()
                if nested_type in _LEAF_TYPES or nested_type in _BLOB_LEAF_TYPES:
                    blob = _cached_get_blob(get_blob, cache, blob_id)
                    _mark_ref(blob_id, blob)
                    if (
                        blob is None
                        and type_name == "ConversationStateStructure"
                        and field_no == 1
                    ):
                        lacks_prompt = True
                    continue
                blob = _follow_blob(blob_id, nested_type)
                if blob is None:
                    if type_name == "ConversationStateStructure" and field_no == 1:
                        lacks_prompt = True
                    if type_name == "ConversationStateStructure" and field_no == 8:
                        lacks_turn_or_user = True
                    if type_name == "AgentConversationTurnStructure" and field_no == 1:
                        lacks_turn_or_user = True
                continue
            if nested_type == "ConversationStep":
                _enqueue_inline("step", payload, "ConversationStep", depth)
                continue
            if nested_type in _MESSAGE_TYPES:
                _enqueue_inline("typed", payload, nested_type, depth)
                continue
            if nested_type in _LEAF_TYPES or nested_type in _BLOB_LEAF_TYPES:
                continue
            _enqueue_inline("unknown", payload, "", depth)

        if type_name == "ConversationTurnStructure":
            agent_payloads = [
                bytes(value)
                for field_no, wire_type, value in fields
                if field_no == 1 and wire_type == 2 and isinstance(value, (bytes, bytearray))
            ]
            for payload in agent_payloads:
                agent_bytes = payload
                if len(payload) == 32:
                    agent_bytes = _cached_get_blob(get_blob, cache, payload.hex()) or b""
                if not agent_bytes:
                    continue
                try:
                    agent_fields = _parse_protobuf_fields(agent_bytes)
                except ValueError:
                    continue
                user_fields = [
                    bytes(value)
                    for field_no, wire_type, value in agent_fields
                    if field_no == 1 and wire_type == 2 and isinstance(value, (bytes, bytearray))
                ]
                if not user_fields:
                    lacks_turn_or_user = True
                    continue
                for user_payload in user_fields:
                    if len(user_payload) == 32:
                        user_blob = _cached_get_blob(get_blob, cache, user_payload.hex())
                        if user_blob is None:
                            lacks_turn_or_user = True

    missing_ids = tuple(sorted(missing))
    is_complete = (
        len(missing) == 0
        and not lacks_prompt
        and not lacks_turn_or_user
        and not truncated
    )
    return BlobClosureStatus(
        has_conversation_state=True,
        reachable=len(reachable),
        present=len(present),
        missing=len(missing),
        missing_ids=missing_ids,
        lacks_prompt=lacks_prompt,
        lacks_turn_or_user=lacks_turn_or_user,
        is_complete=is_complete,
        truncated=truncated,
    )


def extract_user_messages_from_blobs(blobs: dict[str, bytes]) -> list[tuple[str, str]]:
    """Return ``(message_id_uuid, text)`` pairs from UserMessage protobuf blobs."""
    messages: list[tuple[str, str]] = []
    if not isinstance(blobs, dict):
        return messages
    for blob in blobs.values():
        if not isinstance(blob, (bytes, bytearray)):
            continue
        try:
            fields = _parse_protobuf_fields(bytes(blob))
        except ValueError:
            continue
        text = ""
        message_id = ""
        for field_no, wire_type, value in fields:
            if wire_type != 2 or not isinstance(value, (bytes, bytearray)):
                continue
            payload = bytes(value)
            if field_no == 1:
                try:
                    text = payload.decode("utf-8")
                except UnicodeDecodeError:
                    text = ""
            elif field_no == 2:
                try:
                    decoded = payload.decode("utf-8")
                except UnicodeDecodeError:
                    decoded = ""
                if len(decoded) == 36:
                    message_id = decoded
        if message_id:
            messages.append((message_id, text))
    return messages
