#!/usr/bin/env python3
from __future__ import annotations
import argparse
import json
import time
import logging
import sys
from datetime import datetime
from dataclasses import dataclass
from typing import Optional, Any, Dict
import pulsar


ANSI_RESET = "\033[0m"
ANSI_GREEN = "\033[32m"
ANSI_YELLOW = "\033[33m"
ANSI_RED = "\033[31m"


def configure_logging(level: str) -> None:
    level_obj = getattr(logging, level.upper(), None)
    if not isinstance(level_obj, int):
        raise ValueError(f"Invalid log level: {level}")
    logging.basicConfig(level=level_obj, format="%(message)s")


log = logging.getLogger("pulsarpoll")


@dataclass
class PulsarPollConfig:
    host: str
    tenant: str
    namespace: str
    topic: str
    field: Optional[str]
    value: Optional[str]
    json_input: Optional[str]
    json_file: Optional[str]
    interval: float
    timeout: float
    count: int
    pretty: bool
    timestamps: bool
    color: bool
    token: Optional[str]
    token_file: Optional[str]
    log_level: str

    @property
    def full_topic(self) -> str:
        return f"persistent://{self.tenant}/{self.namespace}/{self.topic}"

    @property
    def is_write_mode(self) -> bool:
        if self.json_input or self.json_file:
            return True
        if self.field is not None and self.value is not None:
            return True
        return False


def _supports_color() -> bool:
    return sys.stdout.isatty()


def format_line(msg: str, cfg: PulsarPollConfig, kind: str = "info") -> str:
    parts = []
    if cfg.timestamps:
        ts = datetime.now().isoformat(timespec="seconds")
        parts.append(ts)
    parts.append(msg)
    text = " ".join(parts)

    if not cfg.color or not _supports_color():
        return text

    if kind == "read" or msg == "OK":
        color = ANSI_GREEN
    elif kind == "warn":
        color = ANSI_YELLOW
    elif kind == "error":
        color = ANSI_RED
    else:
        # keep other info lines uncolored for minimalism
        return text

    return f"{color}{text}{ANSI_RESET}"


def load_token_string(cfg: PulsarPollConfig) -> Optional[str]:
    if cfg.token:
        return cfg.token
    if cfg.token_file:
        with open(cfg.token_file, "r") as f:
            return f.read().strip()
    return None


def resolve_payload(cfg: PulsarPollConfig) -> Dict[str, Any]:
    if cfg.json_input:
        return json.loads(cfg.json_input)
    if cfg.json_file:
        with open(cfg.json_file, "r") as f:
            return json.load(f)
    return {cfg.field: cfg.value}


def write_mode(client: pulsar.Client, cfg: PulsarPollConfig) -> None:
    if cfg.interval != 1.0:
        log.warning(format_line("Ignoring --interval in write mode.", cfg, kind="warn"))
    if cfg.timeout != 0.0:
        log.warning(format_line("Ignoring --timeout in write mode.", cfg, kind="warn"))
    if cfg.count != 0:
        log.warning(format_line("Ignoring --count in write mode.", cfg, kind="warn"))

    payload_bytes = json.dumps(resolve_payload(cfg)).encode("utf-8")
    producer = client.create_producer(cfg.full_topic)
    producer.send(payload_bytes)
    producer.close()
    log.info(format_line("OK", cfg))


def display_json(payload: bytes, cfg: PulsarPollConfig) -> None:
    try:
        data = json.loads(payload)
        formatted = json.dumps(data, indent=2) if cfg.pretty else json.dumps(data)
        log.info(format_line(f"READ {formatted}", cfg, kind="read"))
    except Exception:
        log.info(format_line(f"READ (raw) {payload}", cfg, kind="read"))


def read_mode(client: pulsar.Client, cfg: PulsarPollConfig) -> None:
    consumer = client.subscribe(
        cfg.full_topic,
        subscription_name="pulsarpoll-poll",
        consumer_type=pulsar.ConsumerType.Shared,
    )

    last_payload: Optional[bytes] = None
    last_new_msg_time = time.monotonic()
    messages_read = 0

    log.info(format_line(f"Polling {cfg.full_topic} every {cfg.interval}s", cfg))

    try:
        while True:
            # Try to receive a new message quickly (short timeout)
            try:
                msg = consumer.receive(timeout_millis=200)
                last_payload = msg.data()
                consumer.acknowledge(msg)

                last_new_msg_time = time.monotonic()
                messages_read += 1

                # Print the new value immediately
                display_json(last_payload, cfg)

                if cfg.count > 0 and messages_read >= cfg.count:
                    log.info(format_line("Done (count reached).", cfg))
                    break

            except pulsar.Timeout:
                pass

            # If we still haven't received a first value: don't print anything
            if last_payload is None:
                if cfg.timeout > 0:
                    idle = time.monotonic() - last_new_msg_time
                    if idle >= cfg.timeout:
                        log.info(format_line("Timeout waiting for first message.", cfg))
                        break
                continue

            # Now we HAVE a value — print at the interval schedule
            now = time.monotonic()
            next_print_due = last_new_msg_time + cfg.interval

            if now >= next_print_due:
                display_json(last_payload, cfg)
                last_new_msg_time = now  # schedule next print

            # Timeout logic for "no new messages"
            if cfg.timeout > 0:
                idle = time.monotonic() - last_new_msg_time
                if idle >= cfg.timeout:
                    log.info(format_line("Timeout (no new messages).", cfg))
                    break

            time.sleep(0.05)

    except KeyboardInterrupt:
        log.info(format_line("Stopped by user.", cfg))
    finally:
        consumer.close()


def parse_args() -> PulsarPollConfig:
    parser = argparse.ArgumentParser(
        description="pulsarpoll: minimal Pulsar read/write CLI."
    )

    parser.add_argument(
        "--host", "-H", dest="host", required=True,
        help="Pulsar broker URL (e.g. pulsar://localhost:6650)",
    )
    parser.add_argument("-tnt", dest="tenant", required=True, help="Pulsar tenant")
    parser.add_argument("-n", dest="namespace", required=True, help="Pulsar namespace")
    parser.add_argument("-t", dest="topic", required=True, help="Topic name")

    parser.add_argument("-f", dest="field", help="Field name for simple write mode")
    parser.add_argument("value", nargs="?", help="Value for simple write mode (requires -f)")

    parser.add_argument("--json", dest="json_input", help="Write JSON directly as a string")
    parser.add_argument("--json-file", dest="json_file", help="Write JSON loaded from a file")

    parser.add_argument(
        "-i", "--interval", dest="interval", type=float, default=1.0,
        help="Polling interval in seconds (read mode; default: 1.0)",
    )
    parser.add_argument(
        "--timeout", dest="timeout", type=float, default=0.0,
        help="Stop after N seconds of inactivity in read mode (0 = never)",
    )
    parser.add_argument(
        "--count", dest="count", type=int, default=0,
        help="Stop after reading N messages in read mode (0 = unlimited)",
    )
    parser.add_argument(
        "--pretty", action="store_true", help="Pretty-print JSON output when reading"
    )

    parser.add_argument(
        "--timestamps", action="store_true",
        help="Prefix output lines with local timestamps",
    )
    parser.add_argument(
        "--no-color", action="store_true",
        help="Disable colored output",
    )

    parser.add_argument("--token", help="Authentication token")
    parser.add_argument("--token-file", help="File containing token")
    parser.add_argument(
        "--log-level", default="INFO",
        help="Log level: DEBUG, INFO, WARNING, ERROR, CRITICAL",
    )

    args = parser.parse_args()

    if (args.field is None) ^ (args.value is None):
        if not args.json_input and not args.json_file:
            parser.error("Simple write mode requires both -f FIELD and VALUE.")

    if args.count < 0:
        parser.error("--count must be >= 0")

    return PulsarPollConfig(
        host=args.host,
        tenant=args.tenant,
        namespace=args.namespace,
        topic=args.topic,
        field=args.field,
        value=args.value,
        json_input=args.json_input,
        json_file=args.json_file,
        interval=args.interval,
        timeout=args.timeout,
        count=args.count,
        pretty=args.pretty,
        timestamps=args.timestamps,
        color=not args.no_color,
        token=args.token,
        token_file=args.token_file,
        log_level=args.log_level,
    )


def main() -> None:
    cfg = parse_args()
    configure_logging(cfg.log_level)

    token_str = load_token_string(cfg)
    client_opts: Dict[str, Any] = {"service_url": cfg.host}
    if token_str:
        client_opts["authentication"] = pulsar.AuthenticationToken(token_str)

    client = pulsar.Client(**client_opts)

    try:
        if cfg.is_write_mode:
            write_mode(client, cfg)
        else:
            read_mode(client, cfg)
    finally:
        client.close()


if __name__ == "__main__":
    main()
