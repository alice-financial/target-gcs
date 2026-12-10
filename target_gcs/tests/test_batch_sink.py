import io
import logging
from decimal import Decimal

import meteorjson as orjson
import pytest

import target_gcs.sinks as sinks
from target_gcs.sinks import GCSBatchSink, GCSSink, build_client
from target_gcs.target import TargetGCS

KEY_NAMING_CONVENTION = "{stream}/export_date={date}/{timestamp}.jsonl"


class FakeHandle(io.BytesIO):
    def __init__(self, uri, written):
        super().__init__()
        self.uri = uri
        self.written = written

    def close(self):
        self.written.append((self.uri, self.getvalue()))
        super().close()


@pytest.fixture
def written(monkeypatch):
    """Capture what the sink writes instead of talking to GCS."""
    written = []
    monkeypatch.setattr(
        sinks.smart_open,
        "open",
        lambda uri, mode, transport_params=None: FakeHandle(uri, written),
    )
    monkeypatch.setattr(sinks, "build_client", lambda config: object())
    return written


@pytest.fixture
def frozen_time(monkeypatch):
    monkeypatch.setattr(sinks.time, "time", lambda: 1700000000.2)


def build_batch_sink(config=None):
    config = {
        "bucket_name": "test-bucket",
        "key_prefix": "target_gcs",
        "key_naming_convention": KEY_NAMING_CONVENTION,
        **(config or {}),
    }
    return GCSBatchSink(
        TargetGCS(config=config), "public-versions", {"properties": {}}, key_properties=[]
    )


def test_timestamps_increase_within_the_same_second(frozen_time):
    subject = build_batch_sink()
    assert [subject.next_timestamp() for _ in range(3)] == [
        1700000000,
        1700000001,
        1700000002,
    ]


def test_timestamp_follows_the_clock_once_it_catches_up(monkeypatch):
    now = [1700000000.0]
    monkeypatch.setattr(sinks.time, "time", lambda: now[0])
    subject = build_batch_sink()
    assert subject.next_timestamp() == 1700000000
    now[0] = 1700000100.0
    assert subject.next_timestamp() == 1700000100


def test_batches_in_the_same_second_go_to_separate_objects(written, frozen_time):
    subject = build_batch_sink()
    subject.process_batch({"records": [{"id": 1}, {"id": 2}]})
    subject.process_batch({"records": [{"id": 3}]})

    uris = [uri for uri, _ in written]
    assert len(set(uris)) == 2
    assert uris == sorted(uris)
    assert uris[0].startswith("gs://test-bucket/target_gcs/public-versions/export_date=")
    assert uris[0].endswith("/1700000000.jsonl")
    assert uris[1].endswith("/1700000001.jsonl")


def test_batch_is_written_as_jsonl(written, frozen_time):
    subject = build_batch_sink()
    subject.process_batch({"records": [{"id": 1}, {"id": 2}]})

    _, body = written[0]
    assert [orjson.loads(line) for line in body.splitlines()] == [{"id": 1}, {"id": 2}]


def test_batch_writes_decimals_as_floats(written, frozen_time):
    subject = build_batch_sink()
    subject.process_batch(
        {
            "records": [
                {
                    "id": 1,
                    "confidence": Decimal("0.95"),
                    "object": {"latitude": Decimal("40.7128"), "rates": [Decimal("1.5")]},
                    "bad": Decimal("NaN"),
                }
            ]
        }
    )

    _, body = written[0]
    assert orjson.loads(body) == {
        "id": 1,
        "confidence": 0.95,
        "object": {"latitude": 40.7128, "rates": [1.5]},
        "bad": None,
    }


def test_floats_in_singer_messages_are_written_unchanged(written, frozen_time):
    """singer-sdk turns floats in incoming messages into Decimals; they must still write."""
    record = {"id": 1, "confidence": 0.95, "object": {"latitude": 40.7128, "whole": 2.0}}
    messages = [
        {
            "type": "SCHEMA",
            "stream": "public-versions",
            "schema": {"properties": {"id": {"type": "integer"}}},
            "key_properties": ["id"],
        },
        {"type": "RECORD", "stream": "public-versions", "record": record},
    ]
    target = TargetGCS(
        config={
            "bucket_name": "test-bucket",
            "key_naming_convention": KEY_NAMING_CONVENTION,
            "add_record_metadata": False,
        }
    )

    target.listen(io.StringIO("".join(orjson.dumps(m).decode() + "\n" for m in messages)))

    _, body = written[0]
    assert body == orjson.dumps(record) + b"\n"


def test_record_sink_writes_decimals_as_floats(written):
    sink = GCSSink(
        TargetGCS(config={"bucket_name": "test-bucket"}),
        "my_stream",
        {"properties": {}},
        key_properties=[],
    )
    sink.process_record({"id": 1, "confidence": Decimal("0.95")}, {})
    sink.gcs_write_handle.close()

    _, body = written[0]
    assert orjson.loads(body) == {"id": 1, "confidence": 0.95}


def test_warns_when_naming_convention_has_no_timestamp(caplog):
    with caplog.at_level(logging.WARNING):
        build_batch_sink({"key_naming_convention": "{stream}/data.jsonl"})
    assert "no {timestamp} token" in caplog.text


def test_does_not_warn_with_timestamp_in_naming_convention(caplog):
    with caplog.at_level(logging.WARNING):
        build_batch_sink()
    assert "no {timestamp} token" not in caplog.text


@pytest.fixture
def fake_client(monkeypatch):
    calls = []
    monkeypatch.setattr(
        sinks.Client,
        "from_service_account_info",
        classmethod(lambda cls, info: calls.append(("info", info)) or "info-client"),
    )
    monkeypatch.setattr(
        sinks.Client,
        "from_service_account_json",
        classmethod(lambda cls, path: calls.append(("file", path)) or "file-client"),
    )
    monkeypatch.setattr(sinks.Client, "__init__", lambda self: calls.append(("env", None)))
    return calls


def test_client_from_credentials_json(fake_client):
    client = build_client({"credentials_json": '{"type": "service_account"}'})
    assert client == "info-client"
    assert fake_client == [("info", {"type": "service_account"})]


def test_credentials_json_wins_over_credentials_file(fake_client):
    build_client({"credentials_json": "{}", "credentials_file": "./creds.json"})
    assert fake_client == [("info", {})]


def test_client_from_credentials_file(fake_client):
    client = build_client({"credentials_file": "./creds.json"})
    assert client == "file-client"
    assert fake_client == [("file", "./creds.json")]


def test_client_from_environment(fake_client):
    client = build_client({})
    assert isinstance(client, sinks.Client)
    assert fake_client == [("env", None)]
