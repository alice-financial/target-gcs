"""GCS target sink classes, which handle writing streams.

GCSBatchSink (the default) writes each batch of records to its own GCS object
and closes it before the batch counts as done, so the target never emits
state for records that are not yet stored in GCS.

GCSSink is upstream's sink: it streams every record of a stream into one GCS
object, which only becomes visible when the stream ends.
"""
import time
from collections import defaultdict
from datetime import datetime
from decimal import Decimal
from io import FileIO
from typing import Optional

import meteorjson as orjson
import smart_open
from google.cloud.storage import Client
from singer_sdk.sinks import BatchSink, RecordSink

OUTPUT_FORMAT = "jsonl"


def _json_default(obj):
    """Serialize what orjson can't natively: singer-sdk's Decimals.

    singer-sdk parses every float in an incoming record as a Decimal, and
    orjson refuses Decimals. Writing them back as floats gives the same JSON
    the tap sent (only floats become Decimals; integers stay ints). NaN and
    Infinity are written as null, as orjson does for float NaN and Infinity.
    """
    if isinstance(obj, Decimal):
        return float(obj)
    raise TypeError


def serialize_record(record: dict) -> bytes:
    """Return a record as one line of JSON."""
    return orjson.dumps(record, default=_json_default, option=orjson.OPT_APPEND_NEWLINE)


def build_client(config: dict) -> Client:
    """Return a GCS client from credentials_json, credentials_file or the environment."""
    credentials_json = config.get("credentials_json")
    credentials_path = config.get("credentials_file")
    if credentials_json:
        return Client.from_service_account_info(orjson.loads(credentials_json))
    if credentials_path:
        return Client.from_service_account_json(credentials_path)
    return Client()


def render_key_name(config: dict, stream_name: str, timestamp: int) -> str:
    """Return the object key for a stream, filling in the naming convention's tokens."""
    base_key_name = config.get(
        "key_naming_convention",
        f"{stream_name}_{timestamp}.{OUTPUT_FORMAT}",
    )
    prefixed_key_name = (
        f'{config.get("key_prefix", "")}/{base_key_name}'.replace("//", "/")
    ).lstrip("/")
    date = datetime.today().strftime(config.get("date_format", "%Y-%m-%d"))
    return prefixed_key_name.format_map(
        defaultdict(
            str,
            stream=stream_name,
            date=date,
            timestamp=timestamp,
        )
    )


class GCSSink(RecordSink):
    """GCS target sink class."""

    max_size = 1000  # Max records to write in one batch

    def __init__(self, target, stream_name, schema, key_properties):
        super().__init__(
            target=target,
            stream_name=stream_name,
            schema=schema,
            key_properties=key_properties,
        )
        self._gcs_write_handle: Optional[FileIO] = None
        self._key_name: str = ""

    @property
    def key_name(self) -> str:
        """Return the key name."""
        if not self._key_name:
            self._key_name = render_key_name(
                self.config, self.stream_name, round(time.time())
            )
        return self._key_name

    @property
    def gcs_write_handle(self) -> FileIO:
        """Opens a stream for writing to the target cloud object"""
        if not self._gcs_write_handle:
            self._gcs_write_handle = smart_open.open(
                f'gs://{self.config.get("bucket_name")}/{self.key_name}',
                "wb",
                transport_params=dict(client=build_client(self.config)),
            )
        return self._gcs_write_handle

    @property
    def output_format(self) -> str:
        """In the future maybe we will support more formats"""
        return OUTPUT_FORMAT

    def process_record(self, record: dict, context: dict) -> None:
        """Process the record.

        Developers may optionally read or write additional markers within the
        passed `context` dict from the current batch.
        """
        self.gcs_write_handle.write(serialize_record(record))


class GCSBatchSink(BatchSink):
    """Writes each batch of records to its own GCS object."""

    def __init__(self, target, stream_name, schema, key_properties):
        super().__init__(
            target=target,
            stream_name=stream_name,
            schema=schema,
            key_properties=key_properties,
        )
        self._client: Optional[Client] = None
        self._last_timestamp = 0
        if "{timestamp}" not in self.config.get("key_naming_convention", "{timestamp}"):
            self.logger.warning(
                "key_naming_convention has no {timestamp} token, so every batch of "
                "stream '%s' will be written to the same object and overwrite the "
                "previous one.",
                self.stream_name,
            )

    @property
    def output_format(self) -> str:
        """In the future maybe we will support more formats"""
        return OUTPUT_FORMAT

    @property
    def client(self) -> Client:
        if self._client is None:
            self._client = build_client(self.config)
        return self._client

    def next_timestamp(self) -> int:
        """Return a Unix timestamp in seconds, larger than any this sink returned before.

        Batches can finish within the same second. Taking the wall clock as-is
        would give them the same key, and each would overwrite the last. Bumping
        by one second keeps keys unique and in write order, which is the order
        readers of the bucket (e.g. charon) rely on.
        """
        self._last_timestamp = max(round(time.time()), self._last_timestamp + 1)
        return self._last_timestamp

    def key_name(self) -> str:
        """Return the key name for a new batch."""
        return render_key_name(self.config, self.stream_name, self.next_timestamp())

    def gcs_write_handle(self) -> FileIO:
        """Opens a stream for writing to a new cloud object"""
        return smart_open.open(
            f'gs://{self.config.get("bucket_name")}/{self.key_name()}',
            "wb",
            transport_params=dict(client=self.client),
        )

    def process_batch(self, context: dict) -> None:
        """Write out any prepped records and return once fully written."""
        handle = self.gcs_write_handle()
        for record in context["records"]:
            handle.write(serialize_record(record))
        handle.close()
