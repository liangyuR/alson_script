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

CONNECT_TIMEOUT_SEC = 5.0
RECONNECT_DELAY_SEC = 2.0
# Interval between test rounds (5 minutes).
TEST_INTERVAL_SEC = 5 * 60.0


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


class AlsonProjectLoopClient:
    def __init__(self, config: Config):
        self._config = config
        self._sock: socket.socket | None = None

    def connect(self) -> None:
        self.close()
        sock = socket.create_connection(
            (self._config.host, self._config.port), timeout=CONNECT_TIMEOUT_SEC
        )
        sock.settimeout(None)
        self._sock = sock
        log(f"connected to {self._config.host}:{self._config.port}")

    def close(self) -> None:
        if self._sock is not None:
            try:
                self._sock.close()
            finally:
                self._sock = None

    def is_connected(self) -> bool:
        return self._sock is not None

    def send(self, message: str) -> None:
        if self._sock is None:
            raise ConnectionClosed("socket is not connected")
        self._sock.sendall(message.encode("utf-8"))

    def run_once(self, round_number: int) -> None:
        """Send switch + run commands; do not wait for or read responses."""
        project = self._config.project_name
        log(f"round {round_number}: sending project switch to {project} (no reply)")
        self.send(f"{CHANGE_PRJ},{project}")
        log(f"round {round_number}: sending run trigger (no reply)")
        self.send(RUN_PRJ)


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
                client.run_once(round_number)
                log(
                    f"round {round_number}: check commands sent, "
                    f"project={config.project_name}"
                )

                log(
                    f"waiting {TEST_INTERVAL_SEC / 60:.0f} min before next test round"
                )
                time.sleep(TEST_INTERVAL_SEC)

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
