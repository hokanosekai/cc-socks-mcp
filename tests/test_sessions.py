import json
import os
import socket
from pathlib import Path

import pytest

from cc_socks_mcp.sessions import (
    AmbiguousTargetError,
    LiveSession,
    SavedSession,
    SessionStore,
    TargetNotFoundError,
    TranscriptTurn,
)


def _write_session_json(
    sessions_dir: Path,
    pid: int,
    session_id: str,
    *,
    name: str | None = None,
    cwd: str | None = "/repo/app",
    status: str | None = "idle",
    socket_path: str | None = None,
    peer_protocol: int | None = 1,
    extra: dict | None = None,
) -> Path:
    sessions_dir.mkdir(parents=True, exist_ok=True)
    payload: dict = {
        "pid": pid,
        "sessionId": session_id,
        "name": name,
        "cwd": cwd,
        "status": status,
        "version": "2.1.331",
        "peerProtocol": peer_protocol,
        "messagingSocketPath": socket_path,
        "startedAt": 1700000000,
        "updatedAt": 1700000100,
        "kind": "interactive",
    }
    if extra:
        payload.update(extra)
    path = sessions_dir / f"{pid}.json"
    path.write_text(json.dumps(payload), encoding="utf-8")
    return path


def test_list_live_sessions_filters_self_and_stale_and_skips_corrupt(tmp_path):
    sessions_dir = tmp_path / "sessions"
    sessions_dir.mkdir(parents=True)

    own_pid = os.getppid()
    live_pid = os.getpid()
    dead_pid = 99999999

    sock_path = tmp_path / f"{live_pid}.sock"
    srv = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    try:
        srv.bind(str(sock_path))

        _write_session_json(
            sessions_dir,
            own_pid,
            "sess-self",
            name="antigravity",
            socket_path=str(tmp_path / f"{own_pid}.sock"),
        )
        _write_session_json(
            sessions_dir,
            live_pid,
            "sess-live",
            name="worker",
            cwd="/repo/live",
            socket_path=str(sock_path),
            extra={"peerToken": "should-never-appear"},
        )
        # Companion .key file must be completely ignored and never read/returned.
        (sessions_dir / f"{live_pid}.deadbeef.key").write_text(
            json.dumps({"peerToken": "secret-token-value"}),
            encoding="utf-8",
        )
        _write_session_json(
            sessions_dir,
            dead_pid,
            "sess-dead",
            name="ghost",
            socket_path=str(tmp_path / f"{dead_pid}.sock"),
        )
        (sessions_dir / "corrupt.json").write_text("{bad", encoding="utf-8")

        store = SessionStore(tmp_path, own_pid=own_pid)

        live_only = store.list_live_sessions(include_stale=False)
        assert len(live_only) == 1
        sess = live_only[0]
        assert isinstance(sess, LiveSession)
        assert sess.pid == live_pid
        assert sess.session_id == "sess-live"
        assert sess.name == "worker"
        assert sess.alive is True
        assert sess.socket_exists is True

        serialized = json.dumps(sess.to_dict())
        assert "secret-token-value" not in serialized
        assert "should-never-appear" not in serialized
        assert "peerToken" not in sess.to_dict()

        with_stale = store.list_live_sessions(include_stale=True)
        by_pid = {item.pid: item for item in with_stale}
        assert set(by_pid) == {live_pid, dead_pid}
        assert by_pid[dead_pid].alive is False
        assert by_pid[dead_pid].socket_exists is False

        with_self = store.list_live_sessions(include_stale=False, include_self=True)
        assert {item.pid for item in with_self} == {own_pid, live_pid}

        assert store.is_session_live("sess-live") is True
        assert store.is_session_live("sess-dead") is False
    finally:
        srv.close()


def test_resolve_live_session_ambiguous_name_raises(tmp_path):
    sessions_dir = tmp_path / "sessions"
    pid_a = os.getpid()
    pid_b = os.getppid()

    _write_session_json(sessions_dir, pid_a, "sess-a", name="worker")
    _write_session_json(sessions_dir, pid_b, "sess-b", name="worker")

    store = SessionStore(tmp_path)

    with pytest.raises(AmbiguousTargetError) as exc_info:
        store.resolve_live_session("worker")
    msg = str(exc_info.value)
    assert str(pid_a) in msg
    assert str(pid_b) in msg
    assert "sess-a" in msg
    assert "sess-b" in msg

    assert store.resolve_live_session(pid_a).session_id == "sess-a"
    assert store.resolve_live_session(str(pid_b)).session_id == "sess-b"
    assert store.resolve_live_session("sess-a").pid == pid_a

    with pytest.raises(TargetNotFoundError):
        store.resolve_live_session("missing-target")


def test_list_saved_sessions_extracts_metadata_and_skips_corrupt_jsonl(tmp_path):
    sessions_dir = tmp_path / "sessions"
    _write_session_json(sessions_dir, os.getpid(), "sess-new", name="active")

    proj_a = tmp_path / "projects" / "-repo-a"
    proj_b = tmp_path / "projects" / "-repo-b"
    proj_a.mkdir(parents=True)
    proj_b.mkdir(parents=True)

    old_path = proj_a / "sess-old.jsonl"
    old_lines = [
        json.dumps(
            {
                "type": "user",
                "cwd": "/repo/a",
                "gitBranch": "main",
                "sessionId": "sess-old",
                "message": {"role": "user", "content": "audit config"},
            }
        ),
        json.dumps(
            {
                "type": "custom-title",
                "customTitle": "Old Audit",
                "sessionId": "sess-old",
            }
        ),
    ]
    old_path.write_text("\n".join(old_lines) + "\n", encoding="utf-8")

    new_path = proj_b / "sess-new.jsonl"
    new_lines = [
        json.dumps(
            {
                "type": "user",
                "cwd": "/repo/b",
                "gitBranch": "feat/auth",
                "sessionId": "sess-new",
                "message": {"role": "user", "content": "start work"},
            }
        ),
        "{corrupt-json-line",
        json.dumps(
            {
                "type": "custom-title",
                "customTitle": "Refactor Auth",
                "sessionId": "sess-new",
            }
        ),
        json.dumps(
            {
                "type": "last-prompt",
                "lastPrompt": "Fix the login token bug",
                "sessionId": "sess-new",
            }
        ),
    ]
    new_path.write_text("\n".join(new_lines) + "\n", encoding="utf-8")

    os.utime(old_path, (1700000100, 1700000100))
    os.utime(new_path, (1700000200, 1700000200))

    store = SessionStore(tmp_path)
    saved = store.list_saved_sessions()
    assert [s.session_id for s in saved] == ["sess-new", "sess-old"]

    newest, oldest = saved
    assert isinstance(newest, SavedSession)
    assert newest.custom_title == "Refactor Auth"
    assert newest.last_prompt == "Fix the login token bug"
    assert newest.cwd == "/repo/b"
    assert newest.git_branch == "feat/auth"
    assert newest.project_dir == "-repo-b"
    assert newest.is_live is True
    assert newest.size_bytes == new_path.stat().st_size

    assert oldest.is_live is False
    assert oldest.custom_title == "Old Audit"
    assert oldest.last_prompt == "audit config"

    # Verify JSON-serializable to_dict()
    dumped = json.dumps(newest.to_dict())
    assert "Refactor Auth" in dumped

    assert [s.session_id for s in store.list_saved_sessions(query="login token")] == ["sess-new"]
    assert [s.session_id for s in store.list_saved_sessions(query="old audit")] == ["sess-old"]
    assert [s.session_id for s in store.list_saved_sessions(query="/repo/a")] == ["sess-old"]
    assert [s.session_id for s in store.list_saved_sessions(cwd_filter="/repo/b")] == ["sess-new"]
    assert len(store.list_saved_sessions(limit=1)) == 1


def test_read_transcript_handles_content_blocks_truncation_and_tools(tmp_path):
    proj_dir = tmp_path / "projects" / "-repo-t"
    proj_dir.mkdir(parents=True)
    jsonl_path = proj_dir / "sess-blocks.jsonl"

    long_text = "X" * 5000
    lines = [
        json.dumps(
            {
                "type": "user",
                "timestamp": "2026-12-07T10:00:00Z",
                "sessionId": "sess-blocks",
                "message": {"role": "user", "content": "Inspect screenshot"},
            }
        ),
        "{broken-partial-write",
        json.dumps(
            {
                "type": "assistant",
                "timestamp": "2026-12-07T10:00:05Z",
                "sessionId": "sess-blocks",
                "message": {
                    "role": "assistant",
                    "content": [
                        {"type": "text", "text": "Checking files."},
                        {"type": "tool_use", "name": "Read", "id": "toolu_1"},
                        {"type": "image", "source": {"type": "base64", "data": "abc"}},
                        {"type": "text", "text": long_text},
                    ],
                },
            }
        ),
    ]
    jsonl_path.write_text("\n".join(lines) + "\n", encoding="utf-8")

    store = SessionStore(tmp_path)

    res_no_tools = store.read_transcript(
        "sess-blocks",
        include_tools=False,
        max_chars_per_turn=200,
    )
    assert res_no_tools["session_id"] == "sess-blocks"
    assert res_no_tools["total_turns"] == 2
    assert len(res_no_tools["turns"]) == 2
    assert res_no_tools["turns"][0]["text"] == "Inspect screenshot"
    assert "tool_uses" not in res_no_tools["turns"][0]
    assert "tool_uses" not in res_no_tools["turns"][1]
    assert "Checking files." in res_no_tools["turns"][1]["text"]
    assert "[image]" in res_no_tools["turns"][1]["text"]
    assert len(res_no_tools["turns"][1]["text"]) <= 200

    res_with_tools = store.read_transcript(
        "sess-blocks",
        include_tools=True,
        max_chars_per_turn=200,
    )
    assert res_with_tools["turns"][0]["tool_uses"] == []
    assert res_with_tools["turns"][1]["tool_uses"] == ["Read"]


def test_transcript_offset_and_new_assistant_turn(tmp_path):
    proj_dir = tmp_path / "projects" / "-repo-w"
    proj_dir.mkdir(parents=True)
    jsonl_path = proj_dir / "sess-watch.jsonl"

    initial = [
        json.dumps(
            {
                "type": "user",
                "timestamp": "2026-12-07T10:00:00Z",
                "message": {"role": "user", "content": "hi"},
            }
        ),
        json.dumps(
            {
                "type": "assistant",
                "timestamp": "2026-12-07T10:00:01Z",
                "message": {"role": "assistant", "content": "hello"},
            }
        ),
    ]
    jsonl_path.write_text("\n".join(initial) + "\n", encoding="utf-8")

    store = SessionStore(tmp_path)
    missing_path, missing_offset = store.transcript_offset("does-not-exist")
    assert missing_path is None
    assert missing_offset == 0

    path, offset = store.transcript_offset("sess-watch")
    assert path == jsonl_path
    assert offset == jsonl_path.stat().st_size
    assert store.read_new_assistant_turn(path, offset) is None

    # Appending a user turn should not trigger an assistant turn.
    with path.open("a", encoding="utf-8") as fh:
        fh.write(
            json.dumps(
                {
                    "type": "user",
                    "timestamp": "2026-12-07T10:01:00Z",
                    "message": {"role": "user", "content": "status?"},
                }
            )
            + "\n"
        )
    assert store.read_new_assistant_turn(path, offset) is None

    # Appending a tool_use-only assistant turn (empty text) should keep waiting.
    with path.open("a", encoding="utf-8") as fh:
        fh.write(
            json.dumps(
                {
                    "type": "assistant",
                    "timestamp": "2026-12-07T10:01:02Z",
                    "message": {
                        "role": "assistant",
                        "content": [{"type": "tool_use", "name": "Bash", "id": "t1"}],
                    },
                }
            )
            + "\n"
        )
    assert store.read_new_assistant_turn(path, offset) is None

    # Appending an assistant turn with text returns TranscriptTurn.
    with path.open("a", encoding="utf-8") as fh:
        fh.write(
            json.dumps(
                {
                    "type": "assistant",
                    "timestamp": "2026-12-07T10:01:05Z",
                    "message": {
                        "role": "assistant",
                        "content": [{"type": "text", "text": "All tests pass."}],
                    },
                }
            )
            + "\n"
        )

    turn = store.read_new_assistant_turn(path, offset)
    assert isinstance(turn, TranscriptTurn)
    assert turn.role == "assistant"
    assert turn.text == "All tests pass."
    assert turn.timestamp == "2026-12-07T10:01:05Z"
    assert turn.to_dict()["text"] == "All tests pass."


def test_list_saved_sessions_head_tail_large_file(tmp_path):
    proj_dir = tmp_path / "projects" / "-repo-big"
    proj_dir.mkdir(parents=True)
    big_path = proj_dir / "sess-big.jsonl"

    head_line = json.dumps(
        {
            "type": "user",
            "cwd": "/repo/big",
            "gitBranch": "main",
            "sessionId": "sess-big",
            "message": {"role": "user", "content": "initial prompt"},
        }
    )
    filler_line = json.dumps(
        {
            "type": "assistant",
            "message": {"role": "assistant", "content": "P" * 1000},
        }
    )
    tail_title = json.dumps(
        {
            "type": "custom-title",
            "customTitle": "Large Session Title",
            "sessionId": "sess-big",
        }
    )
    tail_prompt = json.dumps(
        {
            "type": "last-prompt",
            "prompt": "Final tail prompt",
            "sessionId": "sess-big",
        }
    )

    content = "\n".join([head_line] + [filler_line] * 160 + [tail_title, tail_prompt]) + "\n"
    big_path.write_text(content, encoding="utf-8")
    assert big_path.stat().st_size > 150_000

    store = SessionStore(tmp_path)
    saved = store.list_saved_sessions()
    assert len(saved) == 1
    assert saved[0].cwd == "/repo/big"
    assert saved[0].git_branch == "main"
    assert saved[0].custom_title == "Large Session Title"
    assert saved[0].last_prompt == "Final tail prompt"


def test_find_transcript_path_and_read_transcript_slicing(tmp_path):
    sessions_dir = tmp_path / "sessions"
    pid = os.getpid()
    _write_session_json(sessions_dir, pid, "sess-slicing", name="slicer", cwd="/repo/s")

    proj_dir = tmp_path / "projects" / "-repo-s"
    proj_dir.mkdir(parents=True)
    jsonl_path = proj_dir / "sess-slicing.jsonl"

    turns = [
        json.dumps(
            {
                "type": "user" if i % 2 == 0 else "assistant",
                "timestamp": f"2026-12-07T10:00:0{i}Z",
                "message": {
                    "role": "user" if i % 2 == 0 else "assistant",
                    "content": f"turn-{i}",
                },
            }
        )
        for i in range(4)
    ]
    jsonl_path.write_text("\n".join(turns) + "\n", encoding="utf-8")

    store = SessionStore(tmp_path)
    assert store.find_transcript_path(pid) == ("sess-slicing", jsonl_path)
    assert store.find_transcript_path("slicer") == ("sess-slicing", jsonl_path)
    assert store.find_transcript_path("sess-slicing") == ("sess-slicing", jsonl_path)

    with pytest.raises(TargetNotFoundError):
        store.find_transcript_path("unknown-session")

    tail_res = store.read_transcript("slicer", limit=2, tail=True)
    assert [t["text"] for t in tail_res["turns"]] == ["turn-2", "turn-3"]
    assert tail_res["total_turns"] == 4
    assert tail_res["truncated"] is True

    head_res = store.read_transcript(pid, limit=2, tail=False)
    assert [t["text"] for t in head_res["turns"]] == ["turn-0", "turn-1"]
    assert head_res["truncated"] is True


def test_read_transcript_streams_without_full_file_materialization(tmp_path, monkeypatch):
    proj_dir = tmp_path / "projects" / "-repo-stream"
    proj_dir.mkdir(parents=True)
    jsonl_path = proj_dir / "sess-stream.jsonl"

    with jsonl_path.open("w", encoding="utf-8") as fh:
        for i in range(50):
            fh.write(
                json.dumps(
                    {
                        "type": "user" if i % 2 == 0 else "assistant",
                        "timestamp": f"2026-12-07T10:00:{i:02d}Z",
                        "message": {
                            "role": "user" if i % 2 == 0 else "assistant",
                            "content": f"msg-{i} " + ("Z" * 1024),
                        },
                    }
                )
                + "\n"
            )

    def _forbid_full_read(*args, **kwargs):
        raise AssertionError("read_transcript must stream instead of reading whole file")

    monkeypatch.setattr(Path, "read_bytes", _forbid_full_read)
    monkeypatch.setattr(Path, "read_text", _forbid_full_read)

    store = SessionStore(tmp_path)

    tail_res = store.read_transcript("sess-stream", limit=3, tail=True, max_chars_per_turn=40)
    assert tail_res["total_turns"] == 50
    assert tail_res["truncated"] is True
    assert [t["text"].split(" ")[0] for t in tail_res["turns"]] == ["msg-47", "msg-48", "msg-49"]
    assert all(len(t["text"]) <= 40 for t in tail_res["turns"])

    head_res = store.read_transcript("sess-stream", limit=3, tail=False, max_chars_per_turn=40)
    assert head_res["total_turns"] == 50
    assert head_res["truncated"] is True
    assert [t["text"].split(" ")[0] for t in head_res["turns"]] == ["msg-0", "msg-1", "msg-2"]

    zero_res = store.read_transcript("sess-stream", limit=0, tail=True)
    assert zero_res["total_turns"] == 50
    assert zero_res["truncated"] is True
    assert zero_res["turns"] == []


def test_list_saved_sessions_mid_size_file_does_not_split_line_at_32kb(tmp_path):
    proj_dir = tmp_path / "projects" / "-repo-mid"
    proj_dir.mkdir(parents=True)
    mid_path = proj_dir / "sess-mid.jsonl"

    head_line = (
        json.dumps(
            {
                "type": "user",
                "cwd": "/repo/mid",
                "gitBranch": "main",
                "sessionId": "sess-mid",
                "message": {"role": "user", "content": "start"},
            }
        )
        + "\n"
    )
    # Pad so the custom-title record straddles byte offset 32768 (_HEAD_CHUNK_BYTES).
    filler_payload = "A" * (32768 - len(head_line.encode("utf-8")) - 90)
    filler_line = (
        json.dumps(
            {"type": "assistant", "message": {"role": "assistant", "content": filler_payload}}
        )
        + "\n"
    )
    prefix_len = len((head_line + filler_line).encode("utf-8"))
    assert prefix_len < 32768

    boundary_title = (
        json.dumps(
            {
                "type": "custom-title",
                "customTitle": "Boundary Straddling Title " + ("X" * 120),
                "sessionId": "sess-mid",
            }
        )
        + "\n"
    )
    assert prefix_len + len(boundary_title.encode("utf-8")) > 32768

    tail_padding = (
        json.dumps({"type": "assistant", "message": {"role": "assistant", "content": "B" * 20000}})
        + "\n"
    )
    content = head_line + filler_line + boundary_title + tail_padding
    mid_path.write_text(content, encoding="utf-8")
    size = mid_path.stat().st_size
    assert 32 * 1024 < size <= 96 * 1024

    store = SessionStore(tmp_path)
    saved = store.list_saved_sessions()
    assert len(saved) == 1
    assert saved[0].custom_title == "Boundary Straddling Title " + ("X" * 120)


def test_non_ascii_digits_do_not_crash_and_blank_cwd_filter_matches_all(tmp_path):
    sessions_dir = tmp_path / "sessions"
    sessions_dir.mkdir(parents=True)

    # Non-ASCII digit stem ("²".isdigit() is True, int("²") raises ValueError).
    (sessions_dir / "².json").write_text(
        json.dumps({"sessionId": "sess-superscript", "name": "sup"}),
        encoding="utf-8",
    )
    _write_session_json(sessions_dir, os.getpid(), "sess-live-1", name="worker", cwd=None)

    proj_dir = tmp_path / "projects" / "-repo-blank"
    proj_dir.mkdir(parents=True)
    (proj_dir / "sess-saved-1.jsonl").write_text(
        json.dumps(
            {
                "type": "user",
                "sessionId": "sess-saved-1",
                "message": {"role": "user", "content": "hello"},
            }
        )
        + "\n",
        encoding="utf-8",
    )

    store = SessionStore(tmp_path)
    live = store.list_live_sessions(cwd_filter="")
    assert [s.session_id for s in live] == ["sess-live-1"]
    assert [s.session_id for s in store.list_live_sessions(cwd_filter="   ")] == ["sess-live-1"]

    saved = store.list_saved_sessions(cwd_filter="")
    assert [s.session_id for s in saved] == ["sess-saved-1"]

    with pytest.raises(TargetNotFoundError):
        store.resolve_live_session("²")
