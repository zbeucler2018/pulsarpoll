import json
import sys
from typing import Any, Dict, List

import pytest

from pulsarpoll import cli


class DummyProducer:
    def __init__(self) -> None:
        self.sent: List[bytes] = []

    def send(self, payload: bytes) -> None:
        self.sent.append(payload)

    def close(self) -> None:
        pass


class DummyClient:
    def __init__(self, **opts: Any) -> None:
        self.opts = opts
        self.last_topic: str | None = None
        self.producer = DummyProducer()

    def create_producer(self, topic: str) -> DummyProducer:
        self.last_topic = topic
        return self.producer

    # subscribe is not used in these minimal tests
    def subscribe(self, *args: Any, **kwargs: Any) -> Any:  # pragma: no cover
        raise NotImplementedError("subscribe not used in these tests")


def _run_parse_args(monkeypatch: pytest.MonkeyPatch, argv: list[str]) -> cli.PulsarPollConfig:
    monkeypatch.setattr(sys, "argv", ["pulsarpoll"] + argv)
    return cli.parse_args()


def test_parse_args_read_mode_by_default(monkeypatch: pytest.MonkeyPatch) -> None:
    cfg = _run_parse_args(
        monkeypatch,
        [
            "--host",
            "pulsar://localhost:6650",
            "-tnt",
            "public",
            "-n",
            "default",
            "-t",
            "mytopic",
        ],
    )

    assert not cfg.is_write_mode
    assert cfg.host == "pulsar://localhost:6650"
    assert cfg.tenant == "public"
    assert cfg.namespace == "default"
    assert cfg.topic == "mytopic"
    assert cfg.interval == 1.0
    assert cfg.timeout == 0.0
    assert cfg.count == 0
    assert cfg.timestamps is False
    assert cfg.color is True  # default: color enabled unless --no-color


def test_parse_args_simple_write(monkeypatch: pytest.MonkeyPatch) -> None:
    cfg = _run_parse_args(
        monkeypatch,
        [
            "--host",
            "pulsar://localhost:6650",
            "-tnt",
            "public",
            "-n",
            "default",
            "-t",
            "mytopic",
            "-f",
            "temperature",
            "42.1",
        ],
    )

    assert cfg.is_write_mode
    assert cfg.field == "temperature"
    assert cfg.value == "42.1"
    assert cfg.json_input is None
    assert cfg.json_file is None


def test_write_mode_sends_json(monkeypatch: pytest.MonkeyPatch) -> None:
    cfg = cli.PulsarPollConfig(
        host="pulsar://localhost:6650",
        tenant="public",
        namespace="default",
        topic="mytopic",
        field="temperature",
        value="42.1",
        json_input=None,
        json_file=None,
        interval=1.0,
        timeout=0.0,
        count=0,
        pretty=False,
        timestamps=False,
        color=False,
        token=None,
        token_file=None,
        log_level="INFO",
    )

    dummy_client = DummyClient(service_url=cfg.host)

    cli.write_mode(dummy_client, cfg)

    assert len(dummy_client.producer.sent) == 1
    payload = dummy_client.producer.sent[0]
    data: Dict[str, Any] = json.loads(payload.decode("utf-8"))

    assert data == {"temperature": "42.1"}
    assert dummy_client.last_topic == cfg.full_topic
