#!/usr/bin/env python3
from __future__ import annotations

import argparse
import socket
import sys
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any


CHANGE_PRJ = "510"
RUN_PRJ = "210"

PRJ_CHANGE_SUCCESS = "512"
PRJ_CHANGE_FAIL = "511"
REQ_ROBOT_COORD = "000"
SEND_POS = "310"
SCAN_DONE = "408"
RUN_FAILURE_CODES = {
    "403": "run failed",
    "405": "run failed: plan error",
    "406": "run failed: tote empty",
}

CONNECT_TIMEOUT_SEC = 5.0
PROJECT_SWITCH_TIMEOUT_SEC = 10.0
RUN_TIMEOUT_SEC = 60.0
RECONNECT_DELAY_SEC = 2.0
RECV_POLL_TIMEOUT_SEC = 0.2


@dataclass(frozen=True)
class Config:
    host: str
    port: int
    project_name: str


class ConnectionClosed(RuntimeError):
    pass


def log(message: str) -> None:
    timestamp = time.strftime("%Y-%m-%d %H:%M:%S")
    print(f"[{timestamp}] {message}", flush=True)


def _strip_inline_comment(value: str) -> str:
    in_single_quote = False
    in_double_quote = False
    for index, char in enumerate(value):
        if char == "'" and not in_double_quote:
            in_single_quote = not in_single_quote
        elif char == '"' and not in_single_quote:
            in_double_quote = not in_double_quote
        elif char == "#" and not in_single_quote and not in_double_quote:
            return value[:index].rstrip()
    return value.strip()


def _parse_scalar(value: str) -> Any:
    value = _strip_inline_comment(value)
    if len(value) >= 2 and value[0] == value[-1] and value[0] in {"'", '"'}:
        return value[1:-1]
    try:
        return int(value)
    except ValueError:
        return value


def _parse_simple_yaml(text: str) -> dict[str, Any]:
    data: dict[str, Any] = {}
    for line_number, raw_line in enumerate(text.splitlines(), start=1):
        line = raw_line.strip()
        if not line or line.startswith("#"):
            continue
        if ":" not in line:
            raise ValueError(f"invalid config line {line_number}: {raw_line}")
        key, value = line.split(":", 1)
        key = key.strip()
        if not key:
            raise ValueError(f"empty config key on line {line_number}")
        data[key] = _parse_scalar(value.strip())
    return data


def load_config(path: Path) -> Config:
    text = path.read_text(encoding="utf-8")
    try:
        import yaml  # type: ignore[import-not-found]

        raw = yaml.safe_load(text) or {}
    except ModuleNotFoundError:
        raw = _parse_simple_yaml(text)

    if not isinstance(raw, dict):
        raise ValueError("config root must be a mapping")

    missing = [key for key in ("host", "port", "project_name") if key not in raw]
    if missing:
        raise ValueError(f"missing config keys: {', '.join(missing)}")

    host = str(raw["host"]).strip()
    project_name = str(raw["project_name"]).strip()
    if not host:
        raise ValueError("host must not be empty")
    if not project_name:
        raise ValueError("project_name must not be empty")

    try:
        port = int(raw["port"])
    except (TypeError, ValueError) as exc:
        raise ValueError("port must be an integer") from exc
    if port <= 0 or port > 65535:
        raise ValueError("port must be in range 1..65535")

    return Config(host=host, port=port, project_name=project_name)


def normalize_frame(frame: str) -> str:
    first = 0
    last = len(frame)
    while first < last and frame[first] in " \t\r\n[":
        first += 1
    while last > first and frame[last - 1] in " \t\r\n]":
        last -= 1
    return frame[first:last].strip()


def extract_next_frame(buffer: str) -> tuple[str | None, str]:
    semicolon_index = buffer.find(";")
    if semicolon_index != -1:
        return buffer[:semicolon_index], buffer[semicolon_index + 1 :]

    open_index = buffer.find("[")
    if open_index != -1:
        close_index = buffer.find("]", open_index)
        if close_index != -1:
            return buffer[open_index : close_index + 1], buffer[close_index + 1 :]

    return None, buffer


def response_code(frame: str) -> str:
    return frame.split(",", 1)[0].strip()


@dataclass(frozen=True)
class WaitResult:
    ok: bool
    code: str | None
    message: str
    timed_out: bool = False


class AlsonProjectLoopClient:
    def __init__(self, config: Config):
        self._config = config
        self._sock: socket.socket | None = None
        self._recv_buffer = ""

    def connect(self) -> None:
        self.close()
        sock = socket.create_connection(
            (self._config.host, self._config.port), timeout=CONNECT_TIMEOUT_SEC
        )
        sock.settimeout(RECV_POLL_TIMEOUT_SEC)
        self._sock = sock
        self._recv_buffer = ""
        log(f"connected to {self._config.host}:{self._config.port}")

    def close(self) -> None:
        if self._sock is not None:
            try:
                self._sock.close()
            finally:
                self._sock = None
        self._recv_buffer = ""

    def is_connected(self) -> bool:
        return self._sock is not None

    def send(self, message: str) -> None:
        if self._sock is None:
            raise ConnectionClosed("socket is not connected")
        self._sock.sendall(message.encode("utf-8"))

    def _recv_next_frame(self, timeout_sec: float) -> str | None:
        deadline = time.monotonic() + timeout_sec
        while True:
            frame, self._recv_buffer = extract_next_frame(self._recv_buffer)
            if frame is not None:
                normalized = normalize_frame(frame)
                if normalized:
                    return normalized
                continue

            remaining = deadline - time.monotonic()
            if remaining <= 0:
                loose_frame = normalize_frame(self._recv_buffer)
                self._recv_buffer = ""
                return loose_frame or None

            if self._sock is None:
                raise ConnectionClosed("socket is not connected")

            self._sock.settimeout(min(RECV_POLL_TIMEOUT_SEC, remaining))
            try:
                chunk = self._sock.recv(4096)
            except socket.timeout:
                continue

            if not chunk:
                raise ConnectionClosed("peer closed the connection")
            self._recv_buffer += chunk.decode("utf-8", errors="replace")

    def wait_for_codes(
        self,
        *,
        success_codes: set[str],
        failure_messages: dict[str, str],
        timeout_sec: float,
        phase: str,
    ) -> WaitResult:
        deadline = time.monotonic() + timeout_sec
        while True:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return WaitResult(
                    ok=False,
                    code=None,
                    message=f"{phase} timed out after {timeout_sec:.1f}s",
                    timed_out=True,
                )

            frame = self._recv_next_frame(remaining)
            if frame is None:
                return WaitResult(
                    ok=False,
                    code=None,
                    message=f"{phase} timed out after {timeout_sec:.1f}s",
                    timed_out=True,
                )

            code = response_code(frame)
            if code == REQ_ROBOT_COORD:
                log(f"{phase}: received 000 robot-coordinate request, ignored")
                continue
            if code in success_codes:
                return WaitResult(ok=True, code=code, message=f"{phase} ok")
            if code in failure_messages:
                return WaitResult(
                    ok=False,
                    code=code,
                    message=f"{phase} failed: {failure_messages[code]}",
                )

            log(f"{phase}: ignored response frame: {frame}")

    def run_once(self, round_number: int) -> WaitResult:
        self._recv_buffer = ""
        project = self._config.project_name

        log(f"round {round_number}: switching project to {project}")
        self.send(f"{CHANGE_PRJ},{project}")
        switch_result = self.wait_for_codes(
            success_codes={PRJ_CHANGE_SUCCESS},
            failure_messages={PRJ_CHANGE_FAIL: "project change failed"},
            timeout_sec=PROJECT_SWITCH_TIMEOUT_SEC,
            phase="project switch",
        )
        if not switch_result.ok:
            return switch_result

        log(f"round {round_number}: triggering project run")
        self.send(RUN_PRJ)
        return self.wait_for_codes(
            success_codes={SEND_POS, SCAN_DONE},
            failure_messages=RUN_FAILURE_CODES,
            timeout_sec=RUN_TIMEOUT_SEC,
            phase="project run",
        )


def sleep_before_reconnect() -> None:
    log(f"reconnecting after {RECONNECT_DELAY_SEC:.1f}s")
    time.sleep(RECONNECT_DELAY_SEC)


def run_loop(config: Config) -> int:
    client = AlsonProjectLoopClient(config)
    round_number = 0

    try:
        while True:
            try:
                if not client.is_connected():
                    client.connect()

                round_number += 1
                result = client.run_once(round_number)
                if result.ok:
                    log(
                        f"round {round_number}: completed, code={result.code}, "
                        f"project={config.project_name}"
                    )
                    continue

                log(
                    f"round {round_number}: ended as failure, code={result.code}, "
                    f"reason={result.message}"
                )
                if result.timed_out:
                    client.close()
                    sleep_before_reconnect()

            except (OSError, ConnectionClosed) as exc:
                log(f"connection error: {exc}")
                client.close()
                sleep_before_reconnect()
    except KeyboardInterrupt:
        log("stopped by user")
        client.close()
        return 0


def parse_args(argv: list[str]) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Loop-trigger an Alson project over TCP until stopped."
    )
    parser.add_argument("config", type=Path, help="Path to yml config file.")
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(sys.argv[1:] if argv is None else argv)
    try:
        config = load_config(args.config)
    except Exception as exc:
        print(f"failed to load config: {exc}", file=sys.stderr)
        return 2

    return run_loop(config)


if __name__ == "__main__":
    raise SystemExit(main())
