import io
import json
import logging
from collections.abc import Callable, Iterable
from pathlib import Path
from typing import Any

import geopandas as gpd
import modal
import pandas as pd
import pytest
import requests
from botocore.exceptions import ClientError

import modal_app
from asos_parquet import fetch, stations
from asos_parquet.composers import ParquetPublisher
from asos_parquet.config import ASOS_PARQUET_S3_PREFIX, OBS_S3_PREFIX, get_all_network_ids
from asos_parquet.fetch import BulkFetchResult, IncompleteFetchError
from asos_parquet.partitioned import DEFAULT_DATASET_PATH, LEGACY_DATASET_PATH
from asos_parquet.reconcile import compose_partition, parse_windows, written_file_violations
from asos_parquet.station_cache import StationCache
from asos_parquet.stations import StationFetchResult, fetch_all_stations_result
from modal_app import _asos_parquet_s3_prefix, _is_lifecycle_interruption


@pytest.fixture(autouse=True, params=[True, False], ids=["bounded", "full-frame"])
def update_path(request: pytest.FixtureRequest, monkeypatch: pytest.MonkeyPatch) -> bool:
    """Run every test on the batched scheduled update and on its full-frame rollback."""
    monkeypatch.setattr(modal_app, "BOUNDED_SCHEDULED_UPDATE", request.param)
    bounded: bool = request.param
    return bounded


def test_keyboard_interrupt_is_lifecycle_interruption():
    assert _is_lifecycle_interruption(KeyboardInterrupt())


def test_input_cancellation_is_lifecycle_interruption():
    assert _is_lifecycle_interruption(modal.exception.InputCancellation())


def test_ordinary_exception_is_not_lifecycle_interruption():
    assert not _is_lifecycle_interruption(ValueError("boom"))


def test_obs_parquet_v1_is_published_beside_legacy_dataset() -> None:
    assert ASOS_PARQUET_S3_PREFIX == "asos-parquet"
    assert OBS_S3_PREFIX == "obs-parquet/v1"
    assert DEFAULT_DATASET_PATH.as_posix() == "data/obs-parquet/v1"
    assert LEGACY_DATASET_PATH.as_posix() == "data/asos"


def test_scheduled_updater_ignores_obs_parquet_prefix(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("ASOS_S3_PREFIX", raising=False)
    monkeypatch.setenv("OBS_S3_PREFIX", "obs-parquet/v99")

    assert _asos_parquet_s3_prefix() == "asos-parquet"


def test_scheduled_updater_allows_explicit_asos_parquet_prefix(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("ASOS_S3_PREFIX", "/legacy-test/")

    assert _asos_parquet_s3_prefix() == "legacy-test"


def test_ci_deployed_app_runs_only_legacy_asos_publishing() -> None:
    """CI deploys this app on push to main, registering every cron in it.

    Both crons publish the legacy asos-parquet dataset: the hourly update and
    the daily 72 h reconcile, which goes live on merge by design. obs-parquet
    ingest belongs to modal_obs_app.py, which is deployed deliberately; any
    other scheduled function added here would go live on merge.
    """
    source = Path(modal_app.__file__).read_text()

    assert set(modal_app.app.registered_functions) == {"update_asos_data", "reconcile_asos_data"}
    assert source.count("schedule=modal.Cron(") == 2
    assert modal_app._UPDATE_CRON_SCHEDULE == "20,50 * * * *"
    assert modal_app._RECONCILE_CRON_SCHEDULE == "35 5 * * *"
    assert modal_app._RECONCILE_CRON_MONITOR_SLUG == "asos-parquet-reconcile"


def _stations() -> pd.DataFrame:
    return pd.DataFrame(
        {
            "station": ["KAAA"],
            "name": ["Example"],
            "longitude": [-90.0],
            "latitude": [40.0],
            "elevation": [250.0],
            "state": ["IA"],
            "country": ["US"],
            "county": ["Story"],
            "wfo": ["DMX"],
            "tzname": ["America/Chicago"],
            "archive_begin": ["2000-01-01"],
            "archive_end": [None],
            "online": [True],
        }
    )


def _observations(
    valid: str, station: str = "KAAA", tmpf: float = 68.0, longitude: float = -90.0
) -> pd.DataFrame:
    return pd.DataFrame(
        {
            "station": [station],
            "valid": [pd.Timestamp(valid)],
            "longitude": [longitude],
            "latitude": [40.0],
            "state": ["IA"],
            "tmpf": [tmpf],
            "tmpc": [20.0],
            "dwpf": [50.0],
            "dwpc": [10.0],
            "relh": [80.0],
            "drct": [180.0],
            "sknt": [10.0],
            "gust": [15.0],
            "alti": [29.92],
            "mslp": [1013.0],
            "vsby": [10.0],
            "p01i": [0.1],
            "p01m": [2.54],
            "wxcodes": ["RA"],
        }
    )


class FakeS3:
    """A versioned partition and a separate conditional station cache."""

    def __init__(self, partition: Path) -> None:
        self.body = partition.read_bytes()
        self.etag = "etag-1"
        self.version = 1
        self.cache: bytes | None = None
        self.cache_version = 0
        self.cache_read_error: ClientError | None = None
        self.cache_write_error: ClientError | None = None
        self.gets = 0
        self.puts: list[dict[str, Any]] = []
        self.put_errors: list[Exception] = []  # raised by the next PUTs, in order
        self.concurrent_bodies: list[bytes] = []  # one lands just before each next PUT

    def get_object(self, Bucket: str, Key: str) -> dict[str, Any]:
        if Key.endswith(".json"):
            if self.cache_read_error:
                raise self.cache_read_error
            if self.cache is None:
                raise _client_error("NoSuchKey", 404)
            return {"Body": io.BytesIO(self.cache), "ETag": f"cache-{self.cache_version}"}
        self.gets += 1
        return {
            "Body": io.BytesIO(self.body),
            "ETag": f'"{self.etag}"',
            "VersionId": f"v{self.version}",
        }

    def head_object(self, Bucket: str, Key: str) -> dict[str, str]:
        raise AssertionError("the base ETag must come from the same get_object response")

    def replace(self, body: bytes) -> None:
        self.version += 1
        self.body = body
        self.etag = f"etag-{self.version}"

    def put_object(
        self, *, Bucket: str, Key: str, Body: Any, IfMatch: str = "", IfNoneMatch: str = ""
    ) -> dict[str, str]:
        if Key.endswith(".json"):
            if self.cache_write_error:
                raise self.cache_write_error
            if self.cache is None:
                if IfNoneMatch != "*" or IfMatch:
                    raise _client_error("PreconditionFailed", 412)
            elif IfMatch != f"cache-{self.cache_version}" or IfNoneMatch:
                raise _client_error("PreconditionFailed", 412)
            self.cache_version += 1
            self.cache = Body
            return {}
        body = Body.read()
        self.puts.append({"Key": Key, "IfMatch": IfMatch, "body": body})
        if self.concurrent_bodies:
            self.replace(self.concurrent_bodies.pop(0))
        if self.put_errors:
            raise self.put_errors.pop(0)
        if IfMatch != self.etag:
            raise _client_error("PreconditionFailed", 412)
        self.replace(body)
        return {"ETag": f'"{self.etag}"', "VersionId": f"v{self.version}"}

    def put_frame(self, index: int = -1) -> gpd.GeoDataFrame:
        return gpd.read_parquet(io.BytesIO(self.puts[index]["body"]))


def _client_error(code: str, status: int) -> ClientError:
    return ClientError(
        {"Error": {"Code": code, "Message": code}, "ResponseMetadata": {"HTTPStatusCode": status}},
        "PutObject",
    )


NOW = pd.Timestamp("2026-09-28T12:34:00Z")


def _partition_bytes(tmp_path: Path, frames: Iterable[pd.DataFrame], name: str) -> bytes:
    existing = compose_partition(None, pd.concat(frames, ignore_index=True), _stations())
    return ParquetPublisher(tmp_path / name).publish(existing, 2026).read_bytes()


def _base(tmp_path: Path, frames: Iterable[pd.DataFrame]) -> Path:
    path = tmp_path / "base.parquet"
    path.write_bytes(_partition_bytes(tmp_path, frames, "base"))
    return path


@pytest.fixture
def s3_env(monkeypatch: pytest.MonkeyPatch) -> Any:
    monkeypatch.setenv("ASOS_S3_BUCKET", "test-bucket")
    monkeypatch.setenv("ASOS_AWS_ACCESS_KEY_ID", "test")
    monkeypatch.setenv("ASOS_AWS_SECRET_ACCESS_KEY", "test")

    def install(s3: FakeS3) -> FakeS3:
        monkeypatch.setattr("boto3.client", lambda *args, **kwargs: s3)
        return s3

    return install


@pytest.fixture
def fake_s3(s3_env: Any, tmp_path: Path) -> FakeS3:
    s3: FakeS3 = s3_env(FakeS3(_base(tmp_path, [_observations("2026-01-01T00:00:00Z")])))
    return s3


def _fake_stations(
    monkeypatch: pytest.MonkeyPatch,
    frame: pd.DataFrame | list[pd.DataFrame],
    failed: tuple[str, ...] | list[tuple[str, ...]] = (),
) -> list[None]:
    """Serve ``frame``/``failed`` (or the next of a list, one per discovery)."""
    frames = frame if isinstance(frame, list) else [frame]
    faileds = failed if isinstance(failed, list) else [failed]
    calls: list[None] = []

    def discover(
        networks: Any = None, online_only: bool = False, **kwargs: Any
    ) -> StationFetchResult:
        calls.append(None)
        return StationFetchResult(
            frames[min(len(calls), len(frames)) - 1], faileds[min(len(calls), len(faileds)) - 1]
        )

    monkeypatch.setattr(stations, "fetch_all_stations_result", discover)
    return calls


class RecordingFetch:
    """Returns ``observations`` (or the next of a list of frames, one per call)."""

    def __init__(
        self, observations: pd.DataFrame | list[pd.DataFrame], errors: tuple[str, ...]
    ) -> None:
        self.responses = observations if isinstance(observations, list) else [observations]
        self.errors = errors
        self.calls: list[tuple[list[str], pd.Timestamp, pd.Timestamp]] = []

    def __call__(
        self, stations: pd.DataFrame, start: pd.Timestamp, end: pd.Timestamp, **kwargs: Any
    ) -> BulkFetchResult:
        self.calls.append((list(stations["station"]), start, end))
        observations = self.responses[min(len(self.calls), len(self.responses)) - 1]
        return BulkFetchResult(observations, 4, self.errors)


def _fake_fetch(
    monkeypatch: pytest.MonkeyPatch,
    observations: pd.DataFrame | list[pd.DataFrame],
    errors: tuple[str, ...] = (),
) -> RecordingFetch:
    recording = RecordingFetch(observations, errors)
    monkeypatch.setattr(fetch, "fetch_observations_bulk_result", recording)
    return recording


def _recent() -> str:
    return (NOW - pd.Timedelta(hours=1)).isoformat()


MANUAL = "2026-09-28T06:00Z/2026-09-28T12:00Z"


def _manual(spec: str = MANUAL, *, restore: bool = False) -> dict[str, Any]:
    result: dict[str, Any] = modal_app._publish_windows(
        parse_windows(spec), manual=True, restore_retired_metadata=restore, now=NOW
    )
    return result


def test_update_publishes_clean_fetch(monkeypatch: pytest.MonkeyPatch, fake_s3: FakeS3) -> None:
    _fake_stations(monkeypatch, _stations())
    _fake_fetch(monkeypatch, _observations(_recent()))

    result = modal_app._update_asos_data_impl(now=NOW)

    assert result["status"] == "success"
    assert result["observations"] == 1
    assert result["base_etag"] == "etag-1"
    assert result["base_version_id"] == "v1"
    assert result["published_etag"] == "etag-2"
    assert result["published_version_id"] == "v2"
    assert len(fake_s3.puts) == 1
    assert fake_s3.puts[0]["Key"] == "asos-parquet/year=2026/data.parquet"


def test_base_read_is_a_single_get_object(monkeypatch: pytest.MonkeyPatch, fake_s3: FakeS3) -> None:
    # FakeS3.head_object raises: ETag and VersionId must come from the GET itself.
    _fake_stations(monkeypatch, _stations())
    _fake_fetch(monkeypatch, _observations(_recent()))

    modal_app._update_asos_data_impl(now=NOW)

    assert fake_s3.gets == 1
    assert fake_s3.puts[0]["IfMatch"] == "etag-1"


def test_missing_base_partition_is_refused(
    monkeypatch: pytest.MonkeyPatch, fake_s3: FakeS3
) -> None:
    def missing(Bucket: str, Key: str) -> dict[str, Any]:
        raise ClientError({"Error": {"Code": "NoSuchKey", "Message": "missing"}}, "GetObject")

    monkeypatch.setattr(fake_s3, "get_object", missing)
    _fake_stations(monkeypatch, _stations())
    _fake_fetch(monkeypatch, _observations(_recent()))

    with pytest.raises(ValueError, match="refusing to replace its history"):
        modal_app._update_asos_data_impl(now=NOW)

    assert fake_s3.puts == []


def test_hourly_window_is_six_hours(monkeypatch: pytest.MonkeyPatch, fake_s3: FakeS3) -> None:
    _fake_stations(monkeypatch, _stations())
    recording = _fake_fetch(monkeypatch, _observations(_recent()))

    modal_app._update_asos_data_impl(now=NOW)

    assert [(start, end) for _, start, end in recording.calls] == [
        (NOW - pd.Timedelta(hours=6), NOW)
    ]


def test_daily_reconcile_window_is_72_hours_from_the_hour() -> None:
    now = pd.Timestamp("2026-09-28T05:35:10Z")

    windows = modal_app._daily_windows(now)

    assert [(w.start, w.end) for w in windows] == [(pd.Timestamp("2026-09-25T05:00:00Z"), now)]


def test_daily_reconcile_requests_existing_only_stations(
    monkeypatch: pytest.MonkeyPatch, s3_env: Any, tmp_path: Path
) -> None:
    s3_env(
        FakeS3(
            _base(
                tmp_path,
                [_observations("2026-01-01T00:00Z"), _observations("2026-01-01T00:00Z", "KOLD")],
            )
        )
    )
    _fake_stations(monkeypatch, _stations())
    recording = _fake_fetch(monkeypatch, _observations(_recent()))

    result = modal_app._reconcile_asos_data_impl(None, False, now=NOW)

    assert result["status"] == "success"
    assert recording.calls[0][0] == ["KAAA", "KOLD"]


def test_reconcile_refuses_restore_without_explicit_windows() -> None:
    with pytest.raises(ValueError, match="explicit windows"):
        modal_app._reconcile_asos_data_impl(None, True, now=NOW)


def test_update_fails_on_empty_observations(
    monkeypatch: pytest.MonkeyPatch, fake_s3: FakeS3
) -> None:
    _fake_stations(monkeypatch, _stations())
    _fake_fetch(monkeypatch, pd.DataFrame(), errors=("Chunk 0 [...]: HTTP 503 after 5 retries",))

    with pytest.raises(IncompleteFetchError, match="1/4 chunks failed"):
        modal_app._update_asos_data_impl(now=NOW)

    assert fake_s3.puts == []


def test_update_publishes_partial_fetch_then_fails(
    monkeypatch: pytest.MonkeyPatch, fake_s3: FakeS3
) -> None:
    error = "Chunk 3 [2026-09-28T00:00Z–2026-09-28T02:00Z, 1 stations KBBB–KBBB]: HTTP 404"
    _fake_stations(monkeypatch, _stations())
    _fake_fetch(monkeypatch, _observations(_recent()), errors=(error,))

    with pytest.raises(IncompleteFetchError, match="1/4 chunks failed") as excinfo:
        modal_app._update_asos_data_impl(now=NOW)

    assert error in str(excinfo.value)
    assert len(fake_s3.puts) == 1
    assert fake_s3.puts[0]["IfMatch"] == "etag-1"
    assert fake_s3.etag == "etag-2"


def test_update_fails_on_empty_stations(monkeypatch: pytest.MonkeyPatch, fake_s3: FakeS3) -> None:
    _fake_stations(monkeypatch, pd.DataFrame())
    _fake_fetch(monkeypatch, _observations(_recent()))

    with pytest.raises(IncompleteFetchError):
        modal_app._update_asos_data_impl(now=NOW)

    assert fake_s3.puts == []


def _flaky_network_stations(network_id: str, **kwargs: Any) -> pd.DataFrame:
    if network_id == "ZZ_ASOS":
        raise ConnectionError("network down")
    return _stations()


def test_station_discovery_reports_failed_networks(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(stations, "fetch_network_stations", _flaky_network_stations)

    result = fetch_all_stations_result(networks=["IA_ASOS", "ZZ_ASOS"], online_only=True)

    assert result.failed_networks == ("ZZ_ASOS",)
    assert list(result.stations["station"]) == ["KAAA"]


def test_update_publishes_then_fails_when_a_network_is_missing(
    monkeypatch: pytest.MonkeyPatch, fake_s3: FakeS3, caplog: pytest.LogCaptureFixture
) -> None:
    monkeypatch.setattr(stations, "fetch_network_stations", _flaky_network_stations)
    monkeypatch.setattr("asos_parquet.config.get_all_network_ids", lambda: ["IA_ASOS", "ZZ_ASOS"])
    _fake_fetch(monkeypatch, _observations(_recent()))

    with pytest.raises(IncompleteFetchError, match="ZZ_ASOS"):
        modal_app._update_asos_data_impl(now=NOW)

    assert len(fake_s3.puts) == 1
    assert any(r.levelno >= logging.ERROR for r in caplog.records)


def test_conflict_rebases_three_way_without_refetching(
    monkeypatch: pytest.MonkeyPatch, s3_env: Any, tmp_path: Path
) -> None:
    corrected_at = _recent()
    untouched_at = (NOW - pd.Timedelta(hours=2)).isoformat()
    added_at = (NOW - pd.Timedelta(hours=3)).isoformat()
    moved_at = (NOW - pd.Timedelta(hours=4)).isoformat()
    history = _observations("2026-01-01T00:00:00Z")
    s3 = s3_env(
        FakeS3(
            _base(
                tmp_path,
                [
                    history,
                    _observations(corrected_at, tmpf=60.0),
                    _observations(untouched_at, tmpf=60.0),
                    _observations(moved_at, tmpf=60.0),
                ],
            )
        )
    )
    # While we fetch, another run publishes IEM's correction (75) for one of our
    # keys, a coordinate correction for another, and a KNEW row we also fetched;
    # it leaves untouched_at alone.
    s3.concurrent_bodies = [
        _partition_bytes(
            tmp_path,
            [
                history,
                _observations(corrected_at, tmpf=75.0),
                _observations(untouched_at, tmpf=60.0),
                _observations(moved_at, tmpf=60.0, longitude=-91.5),
                _observations(added_at, "KNEW", tmpf=80.0),
            ],
            "concurrent",
        )
    ]
    discoveries = _fake_stations(monkeypatch, _stations())
    recording = _fake_fetch(
        monkeypatch,
        pd.concat(
            [
                _observations(corrected_at, tmpf=68.0),
                _observations(untouched_at, tmpf=68.0),
                _observations(moved_at, tmpf=68.0),
                _observations(added_at, "KNEW", tmpf=68.0),
            ],
            ignore_index=True,
        ),
    )

    result = modal_app._update_asos_data_impl(now=NOW)

    assert result["status"] == "success"
    assert len(recording.calls) == 1  # never re-fetched
    assert len(discoveries) == 2  # re-discovered for the rebased attempt
    assert s3.gets == 2
    assert [put["IfMatch"] for put in s3.puts] == ["etag-1", "etag-2"]
    assert result["base_etag"] == "etag-2"
    assert result["withheld_concurrent"] == {"added": 1, "changed": 2, "removed": 0}
    assert len(result["attempt_seconds"]) == 2
    published = s3.put_frame()
    rows = {
        (row.station, row.valid.isoformat()): (row.tmpf, row.longitude, row.geometry.x)
        for row in published.itertuples()
        if row.valid != pd.Timestamp("2026-01-01T00:00:00Z")
    }
    assert rows == {
        ("KAAA", pd.Timestamp(corrected_at).isoformat()): (75.0, -90.0, -90.0),  # theirs
        ("KAAA", pd.Timestamp(untouched_at).isoformat()): (68.0, -90.0, -90.0),  # ours
        ("KAAA", pd.Timestamp(moved_at).isoformat()): (60.0, -91.5, -91.5),  # theirs
        ("KNEW", pd.Timestamp(added_at).isoformat()): (80.0, -90.0, -90.0),  # theirs
    }


def test_rebase_uses_rediscovered_station_metadata(
    monkeypatch: pytest.MonkeyPatch, s3_env: Any, tmp_path: Path
) -> None:
    # The concurrent writer saw IEM rename KAAA; our rebased attempt re-discovers
    # stations, so the published candidate carries the new name too.
    renamed = _stations().assign(name="Renamed")
    history = _observations("2026-01-01T00:00:00Z")
    s3 = s3_env(FakeS3(_base(tmp_path, [history])))
    concurrent = compose_partition(
        None, pd.concat([history, _observations("2026-09-28T09:00Z", "KB")]), renamed
    )
    s3.concurrent_bodies = [
        ParquetPublisher(tmp_path / "concurrent").publish(concurrent, 2026).read_bytes()
    ]
    discoveries = _fake_stations(monkeypatch, [_stations(), renamed])
    _fake_fetch(monkeypatch, _observations(_recent()))

    result = modal_app._update_asos_data_impl(now=NOW)

    assert result["status"] == "success"
    assert len(discoveries) == 2
    published = s3.put_frame()
    assert set(published.loc[published["station"] == "KAAA", "name"]) == {"Renamed"}
    assert pd.Timestamp(_recent()) in set(published["valid"])


def test_withheld_insert_then_delete_stays_absent(
    monkeypatch: pytest.MonkeyPatch, fake_s3: FakeS3, tmp_path: Path
) -> None:
    # K is absent at our first read; we fetch 68. A writer inserts K=75 (412), then
    # another deletes K (412). The third attempt must not resurrect our stale 68.
    history = _observations("2026-01-01T00:00:00Z")
    fake_s3.concurrent_bodies = [
        _partition_bytes(tmp_path, [history, _observations(_recent(), tmpf=75.0)], "added"),
        _partition_bytes(tmp_path, [history], "removed"),
    ]
    _fake_stations(monkeypatch, _stations())
    recording = _fake_fetch(monkeypatch, _observations(_recent(), tmpf=68.0))

    result = _manual()

    assert result["status"] == "success"
    assert len(recording.calls) == 1
    assert len(fake_s3.puts) == 3
    assert result["withheld_concurrent"] == {"added": 1, "changed": 0, "removed": 0}
    published = fake_s3.put_frame()
    assert pd.Timestamp(_recent()) not in set(published["valid"])


def test_withheld_correction_reverted_keeps_theirs(
    monkeypatch: pytest.MonkeyPatch, s3_env: Any, tmp_path: Path
) -> None:
    # K=60 at our first read; we fetch 68. Writers publish 75 (412), then correct it
    # back to 60 (412). The third attempt publishes their 60, not our 68.
    history = _observations("2026-01-01T00:00:00Z")
    s3 = s3_env(FakeS3(_base(tmp_path, [history, _observations(_recent(), tmpf=60.0)])))
    s3.concurrent_bodies = [
        _partition_bytes(tmp_path, [history, _observations(_recent(), tmpf=75.0)], "c1"),
        _partition_bytes(tmp_path, [history, _observations(_recent(), tmpf=60.0)], "c2"),
    ]
    _fake_stations(monkeypatch, _stations())
    _fake_fetch(monkeypatch, _observations(_recent(), tmpf=68.0))

    result = modal_app._update_asos_data_impl(now=NOW)

    assert result["status"] == "success"
    assert len(s3.puts) == 3
    assert result["withheld_concurrent"] == {"added": 0, "changed": 1, "removed": 0}
    published = s3.put_frame()
    assert published.loc[published["valid"] == pd.Timestamp(_recent()), "tmpf"].tolist() == [60.0]


def _live_iem_table(monkeypatch: pytest.MonkeyPatch, table: pd.DataFrame) -> dict[str, Any]:
    """Discovery returns whatever IEM's table is at call time."""
    iem = {"table": table}
    monkeypatch.setattr(
        stations,
        "fetch_all_stations_result",
        lambda networks=None, online_only=False, **kwargs: StationFetchResult(iem["table"], ()),
    )
    return iem


def test_discovery_after_base_read_sees_metadata_published_before_retry_get(
    monkeypatch: pytest.MonkeyPatch, s3_env: Any, tmp_path: Path
) -> None:
    # After our first 412, IEM renames KAAA and a writer publishes "Renamed" just
    # before our retry GET. Discovering after the GET sees the rename too.
    history = _observations("2026-01-01T00:00:00Z")
    recent = _observations(_recent())
    s3 = s3_env(FakeS3(_base(tmp_path, [history, recent])))
    s3.concurrent_bodies = [
        _partition_bytes(
            tmp_path, [history, recent, _observations("2026-09-28T09:00Z", "KB")], "first"
        )
    ]
    renamed = _stations().assign(name="Renamed")
    corrected = compose_partition(None, pd.concat([history, recent], ignore_index=True), renamed)
    corrected_bytes = ParquetPublisher(tmp_path / "renamed").publish(corrected, 2026).read_bytes()
    iem = _live_iem_table(monkeypatch, _stations())
    get = s3.get_object

    def get_after_rename(Bucket: str, Key: str) -> dict[str, Any]:
        if s3.gets == 1:
            iem["table"] = renamed
            s3.replace(corrected_bytes)
        return get(Bucket=Bucket, Key=Key)

    monkeypatch.setattr(s3, "get_object", get_after_rename)
    _fake_fetch(monkeypatch, recent)

    result = modal_app._update_asos_data_impl(now=NOW)

    assert result["status"] == "success"
    assert set(s3.put_frame()["name"]) == {"Renamed"}


@pytest.mark.parametrize("manual", [False, True])
def test_lagging_discovery_older_than_base_metadata(
    monkeypatch: pytest.MonkeyPatch, s3_env: Any, tmp_path: Path, manual: bool
) -> None:
    # Current behavior, not new policy: the table we discover (after the base
    # read) wins in scheduled runs even if it is older than the base's metadata;
    # the manual gate rejects the metadata change.
    history = _observations("2026-01-01T00:00:00Z")
    renamed = _stations().assign(name="Renamed")
    base = compose_partition(None, history, renamed)
    path = tmp_path / "base.parquet"
    path.write_bytes(ParquetPublisher(tmp_path / "b").publish(base, 2026).read_bytes())
    s3 = s3_env(FakeS3(path))
    _live_iem_table(monkeypatch, _stations())
    _fake_fetch(monkeypatch, _observations("2026-09-28T07:00:00Z"))

    if manual:
        with pytest.raises(modal_app.AcceptanceGateError, match="metadata changed"):
            _manual()
        assert s3.puts == []
    else:
        assert modal_app._update_asos_data_impl(now=NOW)["status"] == "success"
        assert set(s3.put_frame()["name"]) == {"Example"}


def test_manual_rebase_aborts_on_a_failed_network(
    monkeypatch: pytest.MonkeyPatch, fake_s3: FakeS3, tmp_path: Path
) -> None:
    fake_s3.concurrent_bodies = [
        _partition_bytes(
            tmp_path,
            [_observations("2026-01-01T00:00:00Z"), _observations("2026-09-28T09:00Z", "KB")],
            "concurrent",
        )
    ]
    _fake_stations(monkeypatch, _stations(), failed=[(), ("ZZ_ASOS",)])
    recording = _fake_fetch(monkeypatch, _observations("2026-09-28T07:00:00Z"))

    with pytest.raises(IncompleteFetchError, match="ZZ_ASOS"):
        _manual()

    assert len(recording.calls) == 1
    assert len(fake_s3.puts) == 1  # the 412'd first attempt only


def test_two_conflicts_then_publish_on_third_etag(
    monkeypatch: pytest.MonkeyPatch, fake_s3: FakeS3, tmp_path: Path
) -> None:
    history = _observations("2026-01-01T00:00:00Z")
    fake_s3.concurrent_bodies = [
        _partition_bytes(tmp_path, [history, _observations("2026-09-28T09:00Z", "KB")], "c1"),
        _partition_bytes(
            tmp_path,
            [
                history,
                _observations("2026-09-28T09:00Z", "KB"),
                _observations("2026-09-28T10:00Z", "KC"),
            ],
            "c2",
        ),
    ]
    _fake_stations(monkeypatch, _stations())
    recording = _fake_fetch(monkeypatch, _observations(_recent()))

    result = modal_app._update_asos_data_impl(now=NOW)

    assert result["status"] == "success"
    assert len(recording.calls) == 1
    assert fake_s3.gets == 3
    assert [put["IfMatch"] for put in fake_s3.puts] == ["etag-1", "etag-2", "etag-3"]
    assert result["base_etag"] == "etag-3"
    assert set(fake_s3.put_frame()["station"]) == {"KAAA", "KB", "KC"}


def test_third_conflict_raises(monkeypatch: pytest.MonkeyPatch, fake_s3: FakeS3) -> None:
    fake_s3.put_errors = [_client_error("PreconditionFailed", 412)] * 3
    _fake_stations(monkeypatch, _stations())
    recording = _fake_fetch(monkeypatch, _observations(_recent()))

    with pytest.raises(ClientError, match="PreconditionFailed"):
        modal_app._update_asos_data_impl(now=NOW)

    assert len(fake_s3.puts) == 3
    assert fake_s3.gets == 3
    assert len(recording.calls) == 1


def test_other_put_error_raises(monkeypatch: pytest.MonkeyPatch, fake_s3: FakeS3) -> None:
    fake_s3.put_errors = [_client_error("AccessDenied", 403)]
    _fake_stations(monkeypatch, _stations())
    _fake_fetch(monkeypatch, _observations(_recent()))

    with pytest.raises(ClientError, match="AccessDenied"):
        modal_app._update_asos_data_impl(now=NOW)

    assert len(fake_s3.puts) == 1
    assert fake_s3.gets == 1


def test_manual_reconcile_publishes_clean_fetch(
    monkeypatch: pytest.MonkeyPatch, fake_s3: FakeS3
) -> None:
    _fake_stations(monkeypatch, _stations())
    _fake_fetch(monkeypatch, _observations("2026-09-28T07:00:00Z"))

    result = _manual()

    assert result["status"] == "success"
    assert result["windows"] == [str(window) for window in parse_windows(MANUAL)]
    assert len(fake_s3.puts) == 1


def test_manual_reconcile_refuses_a_failed_chunk(
    monkeypatch: pytest.MonkeyPatch, fake_s3: FakeS3
) -> None:
    _fake_stations(monkeypatch, _stations())
    _fake_fetch(monkeypatch, _observations("2026-09-28T07:00:00Z"), errors=("Chunk 1: HTTP 503",))

    with pytest.raises(IncompleteFetchError, match="HTTP 503"):
        _manual()

    assert fake_s3.puts == []


def test_manual_reconcile_refuses_a_failed_network(
    monkeypatch: pytest.MonkeyPatch, fake_s3: FakeS3
) -> None:
    _fake_stations(monkeypatch, _stations(), failed=("ZZ_ASOS",))
    _fake_fetch(monkeypatch, _observations("2026-09-28T07:00:00Z"))

    with pytest.raises(IncompleteFetchError, match="ZZ_ASOS"):
        _manual()

    assert fake_s3.puts == []


def test_manual_reconcile_gate_blocks_unrelated_metadata_change(
    monkeypatch: pytest.MonkeyPatch, fake_s3: FakeS3
) -> None:
    # IEM renamed KAAA since the base was written: the partition-wide metadata
    # refresh would rewrite rows outside the windows, which a repair must not do.
    renamed = _stations().assign(name="Renamed")
    _fake_stations(monkeypatch, renamed)
    _fake_fetch(monkeypatch, _observations("2026-09-28T07:00:00Z"))

    with pytest.raises(modal_app.AcceptanceGateError, match="metadata changed"):
        _manual()

    assert fake_s3.puts == []


def test_manual_restore_fills_retired_station_metadata(
    monkeypatch: pytest.MonkeyPatch, s3_env: Any, tmp_path: Path
) -> None:
    s3 = s3_env(
        FakeS3(
            _base(
                tmp_path,
                [
                    _observations("2026-01-01T00:00:00Z"),
                    _observations("2026-03-01T00:53:00Z", "PBI"),
                    _observations("2026-03-01T01:53:00Z", "PBI"),
                ],
            )
        )
    )
    _fake_stations(monkeypatch, _stations())
    _fake_fetch(monkeypatch, _observations("2026-09-28T07:00:00Z"))

    result = _manual(restore=True)

    assert result["status"] == "success"
    published = s3.put_frame()
    pbi = published[published["station"] == "PBI"]
    assert len(pbi) == 2
    assert set(pbi["name"]) == {"WEST PALM BEACH"}
    assert set(pbi["country"]) == {"US"}


def test_pre_boundary_successor_rows_publish_under_old_id(
    monkeypatch: pytest.MonkeyPatch, fake_s3: FakeS3
) -> None:
    djt = _stations().assign(station="DJT", name="West Palm Beach", state="FL")
    _fake_stations(monkeypatch, pd.concat([_stations(), djt], ignore_index=True))
    _fake_fetch(
        monkeypatch,
        pd.concat(
            [
                _observations("2026-07-09T12:53:00Z", "DJT"),
                _observations("2026-07-09T14:53:00Z", "DJT"),
            ],
            ignore_index=True,
        ),
    )

    _manual("2026-07-09T12:00Z/2026-07-09T15:00Z")

    published = fake_s3.put_frame()
    rows = {(row.station, row.valid.isoformat()) for row in published.itertuples()}
    assert ("PBI", "2026-07-09T12:53:00+00:00") in rows
    assert ("DJT", "2026-07-09T14:53:00+00:00") in rows
    assert ("DJT", "2026-07-09T12:53:00+00:00") not in rows


def test_coverage_drop_is_logged_once_and_run_succeeds(
    monkeypatch: pytest.MonkeyPatch,
    s3_env: Any,
    tmp_path: Path,
    caplog: pytest.LogCaptureFixture,
) -> None:
    hours = pd.date_range("2026-09-18T00:53Z", "2026-09-28T10:53Z", freq="h")
    hole = pd.Timestamp("2026-09-27T10:53Z")
    frames = [_observations(hour.isoformat()) for hour in hours if hour != hole]
    s3_env(FakeS3(_base(tmp_path, frames)))
    _fake_stations(monkeypatch, _stations())
    _fake_fetch(monkeypatch, _observations("2026-09-28T11:53:00Z"))

    with caplog.at_level(logging.INFO):
        result = modal_app._update_asos_data_impl(now=NOW)

    assert result["status"] == "success"
    assert result["coverage"]["low_hours"] == 1
    errors = [record for record in caplog.records if record.levelno >= logging.ERROR]
    assert len(errors) == 1
    assert "coverage below" in errors[0].getMessage()


def test_manual_gate_checks_the_written_file_before_every_put(
    monkeypatch: pytest.MonkeyPatch, fake_s3: FakeS3, tmp_path: Path
) -> None:
    fake_s3.concurrent_bodies = [
        _partition_bytes(
            tmp_path,
            [_observations("2026-01-01T00:00:00Z"), _observations("2026-09-28T09:00Z", "KCON")],
            "concurrent",
        )
    ]
    checked: list[tuple[str, str]] = []

    def record(base: Path, candidate: Path) -> tuple[str, ...]:
        checked.append((base.name, candidate.parent.parent.name))
        return ()

    from asos_parquet import reconcile

    diffed: list[int] = []
    diff_partitions = reconcile.diff_partitions

    def record_diff(before: pd.DataFrame, after: pd.DataFrame, *args: Any, **kwargs: Any) -> Any:
        diffed.append(len(before))
        return diff_partitions(before, after, *args, **kwargs)

    monkeypatch.setattr("asos_parquet.reconcile.written_file_violations", record)
    monkeypatch.setattr("asos_parquet.reconcile.diff_partitions", record_diff)
    _fake_stations(monkeypatch, _stations())
    recording = _fake_fetch(monkeypatch, _observations("2026-09-28T07:00:00Z"))

    result = _manual()

    assert result["status"] == "success"
    assert len(recording.calls) == 1
    assert diffed == [1, 2]  # second gate diffs against the concurrent (2-row) base
    assert checked == [("base-1.parquet", "candidate-1"), ("base-2.parquet", "candidate-2")]
    assert [put["IfMatch"] for put in fake_s3.puts] == ["etag-1", "etag-2"]


def test_manual_gate_blocks_written_file_violations(
    monkeypatch: pytest.MonkeyPatch, fake_s3: FakeS3
) -> None:
    monkeypatch.setattr(
        "asos_parquet.reconcile.written_file_violations",
        lambda base, candidate: ("geo covering missing for geometry",),
    )
    _fake_stations(monkeypatch, _stations())
    _fake_fetch(monkeypatch, _observations("2026-09-28T07:00:00Z"))

    with pytest.raises(modal_app.AcceptanceGateError, match="geo covering missing"):
        _manual()

    assert fake_s3.puts == []


@pytest.fixture
def checkins(monkeypatch: pytest.MonkeyPatch) -> list[tuple[str, str]]:
    from asos_parquet import obs

    recorded: list[tuple[str, str]] = []
    monkeypatch.setattr(obs, "setup_logging", lambda: None)
    monkeypatch.setattr(obs, "init_sentry", lambda: None)
    monkeypatch.setattr(obs, "flush", lambda: None)

    def checkin(status: str, check_in_id: str | None = None, **monitor: Any) -> str:
        recorded.append((monitor["monitor_slug"], status))
        return "check-in"

    monkeypatch.setattr(modal_app, "_cron_checkin", checkin)
    return recorded


def test_scheduled_reconcile_checks_in_to_its_own_monitor(
    checkins: list[tuple[str, str]],
) -> None:
    result = modal_app._run_monitored(
        "reconcile_asos_data", lambda: {"status": "success"}, modal_app._RECONCILE_MONITOR
    )

    assert result == {"status": "success"}
    assert checkins == [
        ("asos-parquet-reconcile", "in_progress"),
        ("asos-parquet-reconcile", "ok"),
    ]


def test_monitored_failure_checks_in_error(checkins: list[tuple[str, str]]) -> None:
    def fail() -> dict[str, Any]:
        raise ValueError("boom")

    with pytest.raises(ValueError):
        modal_app._run_monitored("update_asos_data", fail, modal_app._UPDATE_MONITOR)

    assert checkins == [("asos-parquet-update", "in_progress"), ("asos-parquet-update", "error")]


def test_lifecycle_interruption_leaves_check_in_open(checkins: list[tuple[str, str]]) -> None:
    def interrupted() -> dict[str, Any]:
        raise KeyboardInterrupt

    with pytest.raises(KeyboardInterrupt):
        modal_app._run_monitored("reconcile_asos_data", interrupted, modal_app._RECONCILE_MONITOR)

    assert checkins == [("asos-parquet-reconcile", "in_progress")]


def test_manual_reconcile_does_not_check_in(checkins: list[tuple[str, str]]) -> None:
    modal_app._run_monitored("reconcile_asos_data", lambda: {"status": "success"}, None)

    assert checkins == []


# --- year rollover -----------------------------------------------------------


class BucketS3:
    """Several keys with ETag/VersionId, IfMatch and IfNoneMatch="*"; a missing key 404s."""

    def __init__(self, objects: dict[int, bytes]) -> None:
        self.objects = {_key(year): (body, f"etag-{year}-1") for year, body in objects.items()}
        self.versions = dict.fromkeys(self.objects, 1)
        self.puts: list[dict[str, Any]] = []
        self.put_errors: dict[str, Exception] = {}  # raised by the next PUT of that key
        self.concurrent: dict[str, bytes] = {}  # lands just before the next PUT of that key

    @staticmethod
    def _missing(operation: str) -> ClientError:
        code = "NoSuchKey" if operation == "GetObject" else "404"
        return ClientError({"Error": {"Code": code, "Message": "missing"}}, operation)

    def get_object(self, Bucket: str, Key: str) -> dict[str, Any]:
        if Key not in self.objects:
            raise self._missing("GetObject")
        body, etag = self.objects[Key]
        return {"Body": io.BytesIO(body), "ETag": f'"{etag}"', "VersionId": etag}

    def head_object(self, Bucket: str, Key: str) -> dict[str, Any]:
        if Key not in self.objects:
            raise self._missing("HeadObject")
        return {"ETag": f'"{self.objects[Key][1]}"'}

    def _replace(self, key: str, body: bytes) -> str:
        self.versions[key] = self.versions.get(key, 0) + 1
        etag = f"etag-{key.split('=')[1].split('/')[0]}-{self.versions[key]}"
        self.objects[key] = (body, etag)
        return etag

    def put_object(
        self,
        *,
        Bucket: str,
        Key: str,
        Body: Any,
        IfMatch: str | None = None,
        IfNoneMatch: str | None = None,
    ) -> dict[str, str]:
        body = Body.read()
        self.puts.append({"Key": Key, "IfMatch": IfMatch, "IfNoneMatch": IfNoneMatch, "body": body})
        if Key in self.concurrent:
            self._replace(Key, self.concurrent.pop(Key))
        if Key in self.put_errors:
            raise self.put_errors.pop(Key)
        current = self.objects.get(Key)
        if IfNoneMatch == "*" and current is not None:
            raise _client_error("PreconditionFailed", 412)
        if IfMatch is not None and (current is None or IfMatch != current[1]):
            raise _client_error("PreconditionFailed", 412)
        assert (IfMatch is None) != (IfNoneMatch is None), "every PUT must be conditional"
        etag = self._replace(Key, body)
        return {"ETag": f'"{etag}"', "VersionId": etag}

    def frame(self, year: int) -> gpd.GeoDataFrame:
        return gpd.read_parquet(io.BytesIO(self.objects[_key(year)][0]))

    def put_keys(self) -> list[str]:
        return [put["Key"] for put in self.puts]


def _key(year: int) -> str:
    return f"asos-parquet/year={year}/data.parquet"


def _year_bytes(tmp_path: Path, frames: Iterable[pd.DataFrame], year: int) -> bytes:
    existing = compose_partition(None, pd.concat(frames, ignore_index=True), _stations())
    return ParquetPublisher(tmp_path / f"seed-{year}").publish(existing, year).read_bytes()


ROLLOVER = pd.Timestamp("2027-01-01T02:20:00Z")
DEC31_LATE = "2026-12-31T23:53:00Z"  # IEM published it after the year rolled over
JAN1 = "2027-01-01T00:53:00Z"


@pytest.fixture
def bucket(s3_env: Any, tmp_path: Path) -> BucketS3:
    s3: BucketS3 = s3_env(
        BucketS3({2026: _year_bytes(tmp_path, [_observations("2026-12-31T18:53:00Z")], 2026)})
    )
    return s3


def _both_years() -> pd.DataFrame:
    return pd.concat([_observations(DEC31_LATE), _observations(JAN1)], ignore_index=True)


def _valid(frame: pd.DataFrame) -> list[pd.Timestamp]:
    return sorted(pd.Timestamp(value).tz_convert("UTC") for value in frame["valid"])


def test_hourly_window_crosses_january_first() -> None:
    windows = modal_app._hourly_windows(pd.Timestamp("2027-01-01T02:10:00Z"), 6)

    assert [(w.start, w.end) for w in windows] == [
        (pd.Timestamp("2026-12-31T20:10:00Z"), pd.Timestamp("2027-01-01T02:10:00Z"))
    ]


def test_daily_reconcile_window_crosses_january_first() -> None:
    windows = modal_app._daily_windows(pd.Timestamp("2027-01-02T05:35Z"))

    assert windows[0].start == pd.Timestamp("2026-12-30T05:00Z")


def test_rollover_creates_new_year_and_heals_the_old_tail(
    monkeypatch: pytest.MonkeyPatch, bucket: BucketS3
) -> None:
    _fake_stations(monkeypatch, _stations())
    recording = _fake_fetch(monkeypatch, _both_years())

    result = modal_app._update_asos_data_impl(now=ROLLOVER)

    assert result["status"] == "success"
    assert [(start, end) for _, start, end in recording.calls] == [
        (pd.Timestamp("2027-01-01T00:00Z"), ROLLOVER),
        (ROLLOVER - pd.Timedelta(hours=6), pd.Timestamp("2027-01-01T00:00Z")),
    ]
    assert [(put["Key"], put["IfMatch"], put["IfNoneMatch"]) for put in bucket.puts] == [
        (_key(2027), None, "*"),
        (_key(2026), "etag-2026-1", None),
    ]
    assert _valid(bucket.frame(2027)) == [pd.Timestamp(JAN1)]
    assert _valid(bucket.frame(2026)) == [
        pd.Timestamp("2026-12-31T18:53:00Z"),
        pd.Timestamp(DEC31_LATE),
    ]
    assert [(p["year"], p["base_etag"]) for p in result["partitions"]] == [
        (2027, None),
        (2026, "etag-2026-1"),
    ]


def test_new_year_with_object_station_text_survives_updates_and_daily_reconciliation(
    monkeypatch: pytest.MonkeyPatch, bucket: BucketS3, tmp_path: Path
) -> None:
    # IEM can return object columns even when every non-null value is a string.
    _fake_stations(monkeypatch, _stations().astype({"county": object, "wfo": object}))
    reference = tmp_path / "previous.parquet"
    reference.write_bytes(bucket.objects[_key(2026)][0])
    expected: list[pd.Timestamp] = []
    for run, report in [
        ("00:20", "00:05"),
        ("00:50", "00:35"),
        ("05:35", "04:53"),
        ("05:50", "05:40"),
    ]:
        now = pd.Timestamp(f"2027-01-01T{run}Z")
        valid = f"2027-01-01T{report}Z"
        expected.append(pd.Timestamp(valid))
        _fake_fetch(monkeypatch, _observations(valid))
        if run == "05:35":
            modal_app._reconcile_asos_data_impl(None, False, now=now)
        else:
            modal_app._update_asos_data_impl(now=now)

        assert _valid(bucket.frame(2027)) == expected
        published = tmp_path / "published.parquet"
        published.write_bytes(bucket.objects[_key(2027)][0])
        assert not written_file_violations(reference, published)


def test_rollover_publishes_into_the_new_year_once_it_exists(
    monkeypatch: pytest.MonkeyPatch, bucket: BucketS3, tmp_path: Path
) -> None:
    bucket.objects[_key(2027)] = (
        _year_bytes(tmp_path, [_observations("2027-01-01T00:10:00Z")], 2027),
        "etag-2027-1",
    )
    _fake_stations(monkeypatch, _stations())
    _fake_fetch(monkeypatch, _both_years())

    modal_app._update_asos_data_impl(now=ROLLOVER)

    assert bucket.puts[0]["IfMatch"] == "etag-2027-1"
    assert _valid(bucket.frame(2027)) == [
        pd.Timestamp("2027-01-01T00:10:00Z"),
        pd.Timestamp(JAN1),
    ]


def test_daily_reconcile_heals_the_old_tail_after_rollover(
    monkeypatch: pytest.MonkeyPatch, bucket: BucketS3
) -> None:
    _fake_stations(monkeypatch, _stations())
    _fake_fetch(monkeypatch, _both_years())

    result = modal_app._reconcile_asos_data_impl(None, False, now=pd.Timestamp("2027-01-02T05:35Z"))

    assert result["status"] == "success"
    assert bucket.put_keys() == [_key(2027), _key(2026)]
    assert pd.Timestamp(DEC31_LATE) in _valid(bucket.frame(2026))


def test_new_year_partition_waits_for_its_first_rows(
    monkeypatch: pytest.MonkeyPatch, bucket: BucketS3
) -> None:
    # 00:20Z on January 1: IEM has nothing for the new year yet.
    _fake_stations(monkeypatch, _stations())
    _fake_fetch(monkeypatch, _observations(DEC31_LATE))

    result = modal_app._update_asos_data_impl(now=pd.Timestamp("2027-01-01T00:20Z"))

    assert result["status"] == "success"
    assert bucket.put_keys() == [_key(2026)]
    assert _key(2027) not in bucket.objects
    assert [(p["year"], p["status"]) for p in result["partitions"]] == [
        (2027, "empty"),
        (2026, "success"),
    ]


def test_rollover_run_that_fetches_nothing_fails(
    monkeypatch: pytest.MonkeyPatch, bucket: BucketS3
) -> None:
    _fake_stations(monkeypatch, _stations())
    _fake_fetch(monkeypatch, pd.DataFrame())

    with pytest.raises(IncompleteFetchError, match="No observations fetched"):
        modal_app._update_asos_data_impl(now=ROLLOVER)

    assert bucket.puts == []


def test_new_year_partition_empty_after_rollover_window_fails(
    monkeypatch: pytest.MonkeyPatch, bucket: BucketS3
) -> None:
    # 06:20Z: the hourly window no longer reaches 2026, so an empty fetch is an outage.
    _fake_stations(monkeypatch, _stations())
    _fake_fetch(monkeypatch, pd.DataFrame())

    with pytest.raises(IncompleteFetchError, match="No observations fetched"):
        modal_app._update_asos_data_impl(now=pd.Timestamp("2027-01-01T06:20Z"))

    assert bucket.puts == []


def test_new_year_partition_is_created_by_a_later_single_year_run(
    monkeypatch: pytest.MonkeyPatch, bucket: BucketS3
) -> None:
    _fake_stations(monkeypatch, _stations())
    _fake_fetch(monkeypatch, _observations("2027-01-01T05:53:00Z"))

    result = modal_app._update_asos_data_impl(now=pd.Timestamp("2027-01-01T06:20Z"))

    assert result["status"] == "success"
    assert result["base_etag"] is None
    assert bucket.puts[0]["IfNoneMatch"] == "*"


def test_missing_current_partition_after_the_first_week_is_refused(
    monkeypatch: pytest.MonkeyPatch, bucket: BucketS3
) -> None:
    _fake_stations(monkeypatch, _stations())
    _fake_fetch(monkeypatch, _observations("2027-01-09T11:53:00Z"))

    with pytest.raises(ValueError, match="refusing to replace its history"):
        modal_app._update_asos_data_impl(now=pd.Timestamp("2027-01-09T12:20Z"))

    assert bucket.puts == []


def test_new_year_partition_requires_the_previous_year(
    monkeypatch: pytest.MonkeyPatch, s3_env: Any
) -> None:
    bucket = s3_env(BucketS3({}))
    _fake_stations(monkeypatch, _stations())
    _fake_fetch(monkeypatch, _observations("2027-01-01T05:53:00Z"))

    with pytest.raises(ValueError, match="year=2026"):
        modal_app._update_asos_data_impl(now=pd.Timestamp("2027-01-01T06:20Z"))

    assert bucket.puts == []


def test_past_year_partition_is_never_created(
    monkeypatch: pytest.MonkeyPatch, s3_env: Any, tmp_path: Path
) -> None:
    bucket = s3_env(BucketS3({}))
    _fake_stations(monkeypatch, _stations())
    _fake_fetch(monkeypatch, _both_years())

    with pytest.raises(ValueError, match="year=2026"):
        modal_app._update_asos_data_impl(now=ROLLOVER)

    assert _key(2026) not in bucket.objects


def test_one_partition_failing_still_publishes_the_other(
    monkeypatch: pytest.MonkeyPatch, bucket: BucketS3
) -> None:
    bucket.put_errors[_key(2027)] = _client_error("InternalError", 500)
    _fake_stations(monkeypatch, _stations())
    _fake_fetch(monkeypatch, _both_years())

    with pytest.raises(ClientError, match="InternalError"):
        modal_app._update_asos_data_impl(now=ROLLOVER)

    assert pd.Timestamp(DEC31_LATE) in _valid(bucket.frame(2026))
    assert _key(2027) not in bucket.objects


def test_concurrent_creation_of_the_new_year_rebases(
    monkeypatch: pytest.MonkeyPatch, bucket: BucketS3, tmp_path: Path
) -> None:
    theirs = _observations(JAN1, tmpf=10.0)
    bucket.concurrent[_key(2027)] = _year_bytes(
        tmp_path, [theirs, _observations("2027-01-01T00:10:00Z")], 2027
    )
    _fake_stations(monkeypatch, _stations())
    recording = _fake_fetch(monkeypatch, _both_years())

    result = modal_app._update_asos_data_impl(now=ROLLOVER)

    assert len(recording.calls) == 2  # no re-fetch on rebase
    creates = [put for put in bucket.puts if put["Key"] == _key(2027)]
    assert [(put["IfMatch"], put["IfNoneMatch"]) for put in creates] == [
        (None, "*"),
        ("etag-2027-1", None),
    ]
    published = bucket.frame(2027)
    assert list(published.loc[published["valid"] == pd.Timestamp(JAN1), "tmpf"]) == [10.0]
    assert result["partitions"][0]["withheld_concurrent"] == {
        "added": 1,
        "changed": 0,
        "removed": 0,
    }


def test_old_year_coverage_ignores_hours_after_its_end(
    monkeypatch: pytest.MonkeyPatch,
    s3_env: Any,
    tmp_path: Path,
    caplog: pytest.LogCaptureFixture,
) -> None:
    hours = pd.date_range("2026-12-20T00:53Z", "2026-12-31T23:53Z", freq="h")
    history = [_observations(hour.isoformat()) for hour in hours]
    s3_env(BucketS3({2026: _year_bytes(tmp_path, history, 2026)}))
    _fake_stations(monkeypatch, _stations())
    _fake_fetch(monkeypatch, _both_years())

    with caplog.at_level(logging.INFO):
        result = modal_app._update_asos_data_impl(now=pd.Timestamp("2027-01-01T05:20Z"))

    assert result["partitions"][1]["coverage"]["low_hours"] == 0
    assert not [record for record in caplog.records if record.levelno >= logging.ERROR]


def test_manual_reconcile_still_refuses_windows_across_new_year(bucket: BucketS3) -> None:
    with pytest.raises(ValueError, match="not all inside"):
        modal_app._reconcile_asos_data_impl(
            "2026-12-31T20:00Z/2027-01-01T02:00Z", False, now=ROLLOVER
        )


def _refuse_full_frame(monkeypatch: pytest.MonkeyPatch) -> list[str]:
    """Make full-frame reads and the whole-frame publisher raise; record each refusal."""
    refused: list[str] = []
    read_parquet = gpd.read_parquet

    def bounded_read(path: Any, *args: Any, **kwargs: Any) -> gpd.GeoDataFrame:
        if kwargs.get("filters") is None and not isinstance(path, io.BytesIO):
            refused.append(f"read {Path(path).name}")
            raise AssertionError(f"full-frame read of {path}")
        return read_parquet(path, *args, **kwargs)

    def publish(self: ParquetPublisher, observations: gpd.GeoDataFrame, year: int) -> Path:
        refused.append("publish")
        raise AssertionError("whole-frame ParquetPublisher used")

    monkeypatch.setattr(gpd, "read_parquet", bounded_read)
    monkeypatch.setattr(ParquetPublisher, "publish", publish)
    return refused


def test_scheduled_update_never_materializes_the_full_base(
    monkeypatch: pytest.MonkeyPatch, s3_env: Any, tmp_path: Path, update_path: bool
) -> None:
    s3 = s3_env(FakeS3(_base(tmp_path, [_observations("2026-01-01T00:00:00Z")])))
    s3.concurrent_bodies = [
        _partition_bytes(
            tmp_path,
            [_observations("2026-01-01T00:00:00Z"), _observations(_recent(), tmpf=75.0)],
            "concurrent",
        )
    ]
    _fake_stations(monkeypatch, _stations())
    _fake_fetch(monkeypatch, _observations(_recent(), tmpf=68.0))
    refused = _refuse_full_frame(monkeypatch)

    if not update_path:
        # The refusals are real: the full-frame path trips them.
        with pytest.raises(AssertionError, match="full-frame read"):
            modal_app._update_asos_data_impl(now=NOW)
        assert refused == ["read base-1.parquet"]
        assert s3.puts == []
        return

    result = modal_app._update_asos_data_impl(now=NOW)

    assert refused == []
    assert result["status"] == "success"
    assert result["total_records"] == 2
    assert result["withheld_concurrent"] == {"added": 1, "changed": 0, "removed": 0}
    assert [put["IfMatch"] for put in s3.puts] == ["etag-1", "etag-2"]
    published = s3.put_frame()
    assert published.loc[published["valid"] == pd.Timestamp(_recent()), "tmpf"].tolist() == [75.0]


def test_daily_and_manual_reconcile_keep_the_full_frame_path(
    monkeypatch: pytest.MonkeyPatch, fake_s3: FakeS3
) -> None:
    _fake_stations(monkeypatch, _stations())
    _fake_fetch(monkeypatch, _observations("2026-09-28T07:00:00Z"))
    refused = _refuse_full_frame(monkeypatch)

    with pytest.raises(AssertionError, match="full-frame read"):
        modal_app._reconcile_asos_data_impl(None, False, now=NOW)
    with pytest.raises(AssertionError, match="full-frame read"):
        _manual()

    assert refused == ["read base-1.parquet", "read base-1.parquet"]
    assert fake_s3.puts == []


def test_bounded_update_checks_the_written_file_before_put(
    monkeypatch: pytest.MonkeyPatch, fake_s3: FakeS3, update_path: bool
) -> None:
    monkeypatch.setattr(
        "asos_parquet.reconcile.written_file_violations",
        lambda base, candidate: ("geo covering missing for geometry",),
    )
    _fake_stations(monkeypatch, _stations())
    _fake_fetch(monkeypatch, _observations(_recent()))

    if update_path:
        with pytest.raises(modal_app.AcceptanceGateError, match="geo covering missing"):
            modal_app._update_asos_data_impl(now=NOW)
        assert fake_s3.puts == []
    else:  # the full-frame scheduled update never ran this check
        assert modal_app._update_asos_data_impl(now=NOW)["status"] == "success"


def test_bounded_rebase_rejects_a_candidate_that_overwrites_theirs(
    monkeypatch: pytest.MonkeyPatch, fake_s3: FakeS3, tmp_path: Path
) -> None:
    from asos_parquet import reconcile

    history = _observations("2026-01-01T00:00:00Z")
    fake_s3.concurrent_bodies = [
        _partition_bytes(tmp_path, [history, _observations(_recent(), tmpf=75.0)], "c1")
    ]
    # Withhold nothing, so our stale 68 overwrites their added row.
    monkeypatch.setattr(
        reconcile,
        "withhold_concurrent_changes",
        lambda observations, base, current, previous=None: (
            observations,
            reconcile.Withheld(
                pd.MultiIndex.from_tuples(
                    [("KAAA", reconcile._valid_us(_observations(_recent()))[0])],
                    names=["station", "valid"],
                ),
                reconcile._no_keys(),
                reconcile._no_keys(),
            ),
        ),
    )
    _fake_stations(monkeypatch, _stations())
    _fake_fetch(monkeypatch, _observations(_recent(), tmpf=68.0))

    with pytest.raises(modal_app.AcceptanceGateError, match="differ from another writer"):
        modal_app._update_asos_data_impl(now=NOW)

    assert len(fake_s3.puts) == 1  # only the 412'd first attempt


def test_new_partition_created_concurrently_before_if_none_match(
    monkeypatch: pytest.MonkeyPatch, bucket: BucketS3, tmp_path: Path
) -> None:
    # Single-year run: the base is missing at our GET (fingerprint of None), another
    # writer creates it before our IfNoneMatch PUT, and the rebase keeps their row.
    jan1 = "2027-01-01T05:53:00Z"
    bucket.concurrent[_key(2027)] = _year_bytes(
        tmp_path, [_observations(jan1, tmpf=10.0), _observations("2027-01-01T05:10:00Z")], 2027
    )
    _fake_stations(monkeypatch, _stations())
    recording = _fake_fetch(monkeypatch, _observations(jan1, tmpf=68.0))

    result = modal_app._update_asos_data_impl(now=pd.Timestamp("2027-01-01T06:20Z"))

    assert len(recording.calls) == 1
    assert [(put["IfMatch"], put["IfNoneMatch"]) for put in bucket.puts] == [
        (None, "*"),
        ("etag-2027-1", None),
    ]
    assert result["base_etag"] == "etag-2027-1"
    assert result["withheld_concurrent"] == {"added": 1, "changed": 0, "removed": 0}
    assert result["total_records"] == 2
    published = bucket.frame(2027)
    assert list(published.loc[published["valid"] == pd.Timestamp(jan1), "tmpf"]) == [10.0]


def test_restore_retired_metadata_keeps_the_full_frame_path(
    monkeypatch: pytest.MonkeyPatch, fake_s3: FakeS3
) -> None:
    # A direct scheduled-mode caller asking to restore metadata must not take the
    # bounded path, which would silently ignore the request.
    _fake_stations(monkeypatch, _stations())
    _fake_fetch(monkeypatch, _observations(_recent()))
    refused = _refuse_full_frame(monkeypatch)

    with pytest.raises(AssertionError, match="full-frame read"):
        modal_app._publish_windows(
            modal_app._hourly_windows(NOW, 6), manual=False, restore_retired_metadata=True, now=NOW
        )

    assert refused == ["read base-1.parquet"]
    assert fake_s3.puts == []


def test_daily_retries_do_not_change_manual_or_rollback_fetches(
    monkeypatch: pytest.MonkeyPatch, fake_s3: FakeS3, update_path: bool
) -> None:
    discovery_policies: list[Any] = []
    observation_policies: list[Any] = []

    def discover(**kwargs: Any) -> StationFetchResult:
        discovery_policies.append(kwargs.get("retry_policy"))
        return StationFetchResult(_stations(), ())

    def observations(*args: Any, **kwargs: Any) -> BulkFetchResult:
        observation_policies.append(kwargs.get("retry_policy"))
        return BulkFetchResult(_observations(_recent()), 1, ())

    monkeypatch.setattr(stations, "fetch_all_stations_result", discover)
    monkeypatch.setattr(fetch, "fetch_observations_bulk_result", observations)
    modal_app._update_asos_data_impl(now=NOW)
    modal_app._reconcile_asos_data_impl(None, False, now=NOW)
    _manual()

    assert (discovery_policies[0] is not None) is update_path
    if update_path:
        assert observation_policies[0].deadline is discovery_policies[0].deadline
    else:
        assert observation_policies[0] is None
    assert discovery_policies[1] is not None
    assert observation_policies[1].deadline is discovery_policies[1].deadline
    assert discovery_policies[2] is None
    assert observation_policies[2] is None
    assert len(fake_s3.puts) == 3


def test_retry_budget_is_shared_across_year_partitions(
    monkeypatch: pytest.MonkeyPatch, update_path: bool
) -> None:
    policies: list[Any] = []

    def publish(windows: Any, **kwargs: Any) -> dict[str, Any]:
        policies.append(kwargs.get("fetch_deadline"))
        return {"status": "success"}

    monkeypatch.setattr(modal_app, "_publish_windows", publish)
    modal_app._update_asos_data_impl(now=ROLLOVER)

    assert len(policies) == 2
    assert (policies[0] is not None) is update_path
    assert policies[0] is policies[1]


def test_retry_budget_is_shared_across_publication_rebase(
    monkeypatch: pytest.MonkeyPatch, fake_s3: FakeS3, update_path: bool
) -> None:
    policies: list[Any] = []

    def discover(**kwargs: Any) -> StationFetchResult:
        policies.append(kwargs.get("retry_policy"))
        return StationFetchResult(_stations(), ())

    monkeypatch.setattr(stations, "fetch_all_stations_result", discover)
    recording = _fake_fetch(monkeypatch, _observations(_recent()))
    fake_s3.put_errors = [_client_error("PreconditionFailed", 412)]
    result = modal_app._update_asos_data_impl(now=NOW)

    assert result["status"] == "success"
    assert len(policies) == 2
    assert (policies[0] is not None) is update_path
    assert policies[0] is policies[1]
    assert len(recording.calls) == 1


def _network_response() -> requests.Response:
    response = requests.Response()
    response.status_code = 200
    response._content = json.dumps(
        {
            "features": [
                {
                    "properties": {
                        "sid": "KAAA",
                        "sname": "Example",
                        "online": True,
                        "archive_begin": "2000-01-01",
                        "archive_end": None,
                        "elevation": 250.0,
                        "county": "Example",
                        "wfo": "ZZZ",
                        "tzname": "UTC",
                    },
                    "geometry": {"coordinates": [-90.0, 40.0]},
                }
            ]
        }
    ).encode()
    return response


def _observation_response() -> requests.Response:
    response = requests.Response()
    response.status_code = 200
    response._content = b"station,valid,tmpf\nKAAA,2026-09-28 11:34,68\n"
    return response


def _disable_retry_waits(monkeypatch: pytest.MonkeyPatch) -> None:
    from asos_parquet import retry

    monkeypatch.setattr(retry.time, "sleep", lambda seconds: None)
    monkeypatch.setattr(fetch.IEM_PACER, "wait", lambda *args, **kwargs: None)
    monkeypatch.setattr(stations.METADATA_RETRY_PACER, "wait", lambda *args, **kwargs: None)


@pytest.fixture(params=["update", "daily"])
def scheduled_run(
    request: pytest.FixtureRequest, update_path: bool
) -> Callable[[], dict[str, Any]]:
    if request.param == "daily":
        return lambda: modal_app._reconcile_asos_data_impl(None, False, now=NOW)
    if not update_path:
        pytest.skip("the full-frame update rollback uses legacy retries")
    return lambda: modal_app._update_asos_data_impl(now=NOW)


@pytest.mark.parametrize(
    ("failed_endpoint", "failure"),
    [
        ("metadata", requests.ConnectionError),
        ("metadata", requests.exceptions.ChunkedEncodingError),
        ("observations", requests.exceptions.ChunkedEncodingError),
    ],
)
def test_recovered_transport_error_allows_scheduled_publication(
    monkeypatch: pytest.MonkeyPatch,
    fake_s3: FakeS3,
    scheduled_run: Callable[[], dict[str, Any]],
    failed_endpoint: str,
    failure: type[requests.RequestException],
) -> None:
    _disable_retry_waits(monkeypatch)
    monkeypatch.setattr("asos_parquet.config.get_all_network_ids", lambda: ["ZZ_ASOS"])
    monkeypatch.setattr(
        fetch, "parse_observations", lambda *args, **kwargs: _observations(_recent())
    )
    counts = {"metadata": 0, "observations": 0}

    def get(url: str, **kwargs: Any) -> requests.Response:
        endpoint = "metadata" if "/geojson/" in url else "observations"
        counts[endpoint] += 1
        if endpoint == failed_endpoint and counts[endpoint] == 1:
            raise failure("interrupted response")
        if endpoint == "metadata":
            return _network_response()
        return _observation_response()

    monkeypatch.setattr(requests, "get", get)
    result = scheduled_run()

    assert result["status"] == "success"
    assert counts[failed_endpoint] == 2
    assert len(fake_s3.puts) == 1
    assert pd.Timestamp(_recent()) in _valid(fake_s3.put_frame())


def test_exhausted_network_retries_publish_partial_then_raise(
    monkeypatch: pytest.MonkeyPatch,
    fake_s3: FakeS3,
    scheduled_run: Callable[[], dict[str, Any]],
) -> None:
    _disable_retry_waits(monkeypatch)
    monkeypatch.setattr("asos_parquet.config.get_all_network_ids", lambda: ["IA_ASOS", "ZZ_ASOS"])
    calls: list[str] = []

    def get(url: str, **kwargs: Any) -> requests.Response:
        calls.append(url)
        if "ZZ_ASOS" in url:
            raise requests.ConnectionError("transient disconnect")
        return _network_response()

    monkeypatch.setattr(requests, "get", get)
    _fake_fetch(monkeypatch, _observations(_recent()))
    with pytest.raises(IncompleteFetchError, match="ZZ_ASOS"):
        scheduled_run()

    assert sum("ZZ_ASOS" in url for url in calls) == 3
    assert sum("IA_ASOS" in url for url in calls) == 1
    assert len(fake_s3.puts) == 1
    assert pd.Timestamp(_recent()) in _valid(fake_s3.put_frame())


def test_daily_exhausted_chunk_retries_publish_other_chunk_then_raise(
    monkeypatch: pytest.MonkeyPatch, fake_s3: FakeS3
) -> None:
    _disable_retry_waits(monkeypatch)
    _fake_stations(monkeypatch, pd.concat([_stations(), _stations().assign(station="KBBB")]))
    monkeypatch.setattr(fetch, "MAX_STATIONS_PER_CHUNK", 1)
    monkeypatch.setattr(
        fetch, "parse_observations", lambda *args, **kwargs: _observations(_recent())
    )
    calls: list[str] = []

    def get(url: str, **kwargs: Any) -> requests.Response:
        calls.append(url)
        if "KBBB" in url:
            raise requests.exceptions.ChunkedEncodingError("truncated response")
        return _observation_response()

    monkeypatch.setattr(requests, "get", get)
    with pytest.raises(IncompleteFetchError):
        modal_app._reconcile_asos_data_impl(None, False, now=NOW)

    assert sum("KBBB" in url for url in calls) == 6
    assert sum("KAAA" in url for url in calls) == 1
    assert len(fake_s3.puts) == 1
    assert pd.Timestamp(_recent()) in _valid(fake_s3.put_frame())


def test_expired_fetch_budget_on_rebase_keeps_all_failed_discovery_guard(
    monkeypatch: pytest.MonkeyPatch,
    fake_s3: FakeS3,
    update_path: bool,
) -> None:
    if not update_path:
        pytest.skip("the opt-in policy is specific to bounded updates")
    from asos_parquet import retry

    _disable_retry_waits(monkeypatch)
    clock = [100.0]
    monkeypatch.setattr(retry.time, "monotonic", lambda: clock[0])
    monkeypatch.setattr("asos_parquet.config.get_all_network_ids", lambda: ["ZZ_ASOS"])
    calls: list[str] = []

    def get(url: str, **kwargs: Any) -> requests.Response:
        calls.append(url)
        if len(calls) > 1:
            raise requests.ConnectionError("transient disconnect after rebase")
        return _network_response()

    def conflict(**kwargs: Any) -> dict[str, str]:
        clock[0] = 701.0
        raise _client_error("PreconditionFailed", 412)

    monkeypatch.setattr(requests, "get", get)
    _fake_fetch(monkeypatch, _observations(_recent()))
    monkeypatch.setattr(fake_s3, "put_object", conflict)
    original = fake_s3.body
    with pytest.raises(IncompleteFetchError, match="No online stations"):
        modal_app._update_asos_data_impl(now=NOW)

    # Even after retry-budget expiry, discovery gets a fresh first request. Its
    # failure cannot be retried, and the all-failed guard still prevents a PUT.
    assert len(calls) == 2
    assert fake_s3.gets == 2
    assert fake_s3.body == original


def test_healthy_double_rebase_publishes_after_retry_budget_expires(
    monkeypatch: pytest.MonkeyPatch, fake_s3: FakeS3
) -> None:
    from asos_parquet import retry

    _disable_retry_waits(monkeypatch)
    clock = [100.0]
    monkeypatch.setattr(retry.time, "monotonic", lambda: clock[0])
    monkeypatch.setattr("asos_parquet.config.get_all_network_ids", lambda: ["ZZ_ASOS"])
    discoveries: list[float] = []

    def get(url: str, **kwargs: Any) -> requests.Response:
        discoveries.append(clock[0])
        return _network_response()

    original_put = fake_s3.put_object
    attempts = 0

    def put(**kwargs: Any) -> dict[str, str]:
        nonlocal attempts
        if kwargs["Key"].endswith(".json"):
            return original_put(**kwargs)
        attempts += 1
        if attempts < 3:
            clock[0] += 310.0
            raise _client_error("PreconditionFailed", 412)
        return original_put(**kwargs)

    monkeypatch.setattr(requests, "get", get)
    recording = _fake_fetch(monkeypatch, _observations(_recent()))
    monkeypatch.setattr(fake_s3, "put_object", put)

    result = modal_app._update_asos_data_impl(now=NOW)

    assert result["status"] == "success"
    assert discoveries == [100.0]  # rebases reuse the list just saved
    assert attempts == 3
    assert len(recording.calls) == 1
    assert len(fake_s3.puts) == 1
    assert pd.Timestamp(_recent()) in _valid(fake_s3.put_frame())


def test_exhausted_observation_retries_publish_other_chunks_then_raise(
    monkeypatch: pytest.MonkeyPatch,
    fake_s3: FakeS3,
    update_path: bool,
) -> None:
    if not update_path:
        pytest.skip("the opt-in policy is specific to bounded updates")
    _disable_retry_waits(monkeypatch)
    metadata = pd.concat([_stations(), _stations().assign(station="KBBB")], ignore_index=True)
    _fake_stations(monkeypatch, metadata)
    monkeypatch.setattr(fetch, "calculate_optimal_chunk_size", lambda count: 1)
    monkeypatch.setattr(
        fetch, "parse_observations", lambda *args, **kwargs: _observations(_recent())
    )
    calls: list[str] = []

    def get(url: str, **kwargs: Any) -> requests.Response:
        calls.append(url)
        if "station=KBBB" in url:
            raise requests.exceptions.ChunkedEncodingError("IncompleteRead: truncated response")
        return _observation_response()

    monkeypatch.setattr(requests, "get", get)
    with pytest.raises(IncompleteFetchError, match="1/2 chunks failed"):
        modal_app._update_asos_data_impl(now=NOW)

    assert sum("station=KBBB" in url for url in calls) == 6
    assert sum("station=KAAA" in url for url in calls) == 1
    assert len(fake_s3.puts) == 1
    assert pd.Timestamp(_recent()) in _valid(fake_s3.put_frame())


@pytest.mark.parametrize("failure", ["timeout", "empty", "malformed"])
def test_failed_discovery_keeps_stations_without_rolling_back_metadata(
    monkeypatch: pytest.MonkeyPatch, fake_s3: FakeS3, failure: str, caplog: pytest.LogCaptureFixture
) -> None:
    _disable_retry_waits(monkeypatch)
    networks = ["GA_ASOS", "OK_ASOS", "RI_ASOS", "WY_ASOS", "CA_NT_ASOS", "IA_ASOS"]
    monkeypatch.setattr("asos_parquet.config.get_all_network_ids", lambda: networks)
    broken = False

    def get(url: str, **kwargs: Any) -> requests.Response:
        index = next(i for i, network in enumerate(networks) if network in url)
        response = _network_response()
        data = response.json()
        if index:
            data["features"][0]["properties"]["sid"] = f"KAA{index}"
        if broken and "IA_ASOS" not in url:
            if failure == "timeout":
                raise requests.Timeout()
            if failure == "empty":
                data["features"] = []
            else:
                data["features"][0]["properties"]["sid"] = ""
        response._content = json.dumps(data).encode()
        return response

    monkeypatch.setattr(requests, "get", get)
    recording = _fake_fetch(monkeypatch, _observations(_recent()))
    modal_app._update_asos_data_impl(now=NOW)
    # A daily reconciliation could have published a newer name in the meantime.
    base = fake_s3.put_frame()
    base["name"] = "Updated"
    buffer = io.BytesIO()
    base.to_parquet(buffer, index=False, write_covering_bbox=True)
    fake_s3.replace(buffer.getvalue())
    broken = True
    for days in (1, 8):
        caplog.clear()
        now = NOW + pd.Timedelta(days=days)
        recording.responses = [_observations((now - pd.Timedelta(hours=1)).isoformat())]
        result = modal_app._update_asos_data_impl(now=now)
        assert result["status"] == "degraded"
        assert set(recording.calls[-1][0]) == {"KAAA", "KAA1", "KAA2", "KAA3", "KAA4", "KAA5"}
        assert set(fake_s3.put_frame()["name"]) == {"Updated"}
        assert any(r.levelno >= logging.ERROR for r in caplog.records)  # Five of six cached.
        failure = "timeout"


@pytest.mark.parametrize("remaining", [None, 0, 1, 2])
def test_shrinking_online_list_does_not_reset_fallback_age(
    monkeypatch: pytest.MonkeyPatch,
    fake_s3: FakeS3,
    caplog: pytest.LogCaptureFixture,
    remaining: int | None,
) -> None:
    _disable_retry_waits(monkeypatch)
    monkeypatch.setattr("asos_parquet.config.get_all_network_ids", lambda: ["IA_ASOS", "GA_ASOS"])
    ids = ["KAAA", "KAAB", "KAAC", "KAAD"]
    recording = _fake_fetch(monkeypatch, _observations(_recent()))

    def get(url: str, **kwargs: Any) -> requests.Response:
        response = _network_response()
        features = []
        if "IA_ASOS" in url and day > 1:
            raise requests.Timeout()
        if "IA_ASOS" in url and day == 1 and remaining is None:
            response._content = b'{"features": []}'
            return response
        for i, sid in enumerate(ids if "IA_ASOS" in url else ["KBBB"]):
            feature = response.json()["features"][0]
            feature["properties"].update(
                sid=sid, online=day != 1 or sid == "KBBB" or i < (remaining or 0)
            )
            features.append(feature)
        response._content = json.dumps({"features": features}).encode()
        return response

    monkeypatch.setattr(requests, "get", get)
    for day in (0, 1, 2, 3):
        caplog.clear()
        now = NOW + pd.Timedelta(days=day)
        recording.responses = [_observations((now - pd.Timedelta(hours=1)).isoformat())]
        result = modal_app._update_asos_data_impl(now=now)
        rejected = remaining is None or remaining < 2
        expected = ids if not day or rejected else ids[:remaining]
        assert set(recording.calls[-1][0]) == {"KBBB", *expected}
        assert result["status"] == ("degraded" if day > 1 or (day and rejected) else "success")
        assert any(r.levelno >= logging.ERROR for r in caplog.records) == (
            rejected and day in (1, 3)
        )


@pytest.mark.parametrize("code", ["NotFound", "AccessDenied"])
@pytest.mark.parametrize("denied", [False, True])
def test_missing_cache_allows_create_and_write_denial_does_not_stop_publication(
    monkeypatch: pytest.MonkeyPatch,
    fake_s3: FakeS3,
    caplog: pytest.LogCaptureFixture,
    code: str,
    denied: bool,
) -> None:
    _disable_retry_waits(monkeypatch)
    monkeypatch.setattr("asos_parquet.config.get_all_network_ids", lambda: ["IA_ASOS"])
    monkeypatch.setattr(requests, "get", lambda *args, **kwargs: _network_response())
    recording = _fake_fetch(monkeypatch, _observations(_recent()))
    fake_s3.cache_read_error = _client_error(code, 403 if code == "AccessDenied" else 404)
    if denied:
        fake_s3.cache_write_error = _client_error("AccessDenied", 403)
    assert modal_app._update_asos_data_impl(now=NOW)["status"] == "success"
    assert pd.Timestamp(_recent()) in _valid(fake_s3.put_frame())
    errors = [r for r in caplog.records if r.levelno >= logging.ERROR]
    assert bool(errors) == denied
    if denied:
        assert errors[0].exc_info and errors[0].exc_info[1] is fake_s3.cache_write_error
    fake_s3.cache_read_error = None
    monkeypatch.setattr(requests, "get", _station_timeout)
    recording.responses = [_observations("2026-09-29T11:34:00Z")]
    if denied:
        with pytest.raises(IncompleteFetchError):
            modal_app._update_asos_data_impl(now=NEXT_DAY)
    else:
        assert modal_app._update_asos_data_impl(now=NEXT_DAY)["status"] == "degraded"


def _station_timeout(url: str, **kwargs: Any) -> requests.Response:
    raise requests.Timeout()


NEXT_DAY = NOW + pd.Timedelta(days=1)  # every list saved at NOW is due again


def _discover(s3: FakeS3, *networks: str, now: pd.Timestamp = NOW) -> StationFetchResult:
    return fetch_all_stations_result(
        list(networks), online_only=True, cache=StationCache(s3, "test-bucket", "test", now)
    )


@pytest.mark.parametrize(
    ("field", "bad"),
    [
        ("online", 1),
        ("online", None),
        ("sname", " "),
        ("county", 1),
        ("elevation", "x"),
        ("longitude", 181),
        ("latitude", -91),
    ],
)
def test_invalid_live_metadata_cannot_displace_saved_stations(
    monkeypatch: pytest.MonkeyPatch, fake_s3: FakeS3, field: str, bad: Any
) -> None:
    response = _network_response()
    monkeypatch.setattr(requests, "get", lambda *args, **kwargs: response)
    _discover(fake_s3, "IA_ASOS")
    data = response.json()
    feature = data["features"][0]
    feature["properties"]["sid"] = "KBBB"
    if field in ("longitude", "latitude"):
        feature["geometry"]["coordinates"][int(field == "latitude")] = bad
    elif bad is None:
        del feature["properties"][field]
        data["features"].append(response.json()["features"][0])
    else:
        feature["properties"][field] = bad
    response._content = json.dumps(data).encode()
    result = _discover(fake_s3, "IA_ASOS", now=NEXT_DAY)
    assert result.cached_networks == ("IA_ASOS",)
    assert list(result.stations.station) == ["KAAA"]


@pytest.mark.parametrize("damage", ["offline", "blank", "undated", "future"])
def test_unusable_saved_list_cannot_mask_an_outage(
    monkeypatch: pytest.MonkeyPatch, fake_s3: FakeS3, caplog: pytest.LogCaptureFixture, damage: str
) -> None:
    monkeypatch.setattr(requests, "get", lambda *args, **kwargs: _network_response())
    _discover(fake_s3, "IA_ASOS")
    assert fake_s3.cache
    data = json.loads(fake_s3.cache)
    entry = data["IA_ASOS"]
    if damage == "offline":
        entry["rows"][0]["online"] = False
    elif damage == "blank":
        entry["rows"][0]["station"] = ""
    else:
        entry["at"] = "NaT" if damage == "undated" else (NOW + pd.Timedelta(days=1)).isoformat()
    fake_s3.cache = json.dumps(data).encode()
    monkeypatch.setattr(requests, "get", _station_timeout)
    result = _discover(fake_s3, "IA_ASOS")
    assert any(r.levelno >= logging.ERROR for r in caplog.records)
    if damage == "future":
        assert list(result.stations.station) == ["KAAA"]
    else:
        assert result.failed_networks == ("IA_ASOS",)


def test_live_station_wins_after_a_cache_create_conflict(
    monkeypatch: pytest.MonkeyPatch, fake_s3: FakeS3, caplog: pytest.LogCaptureFixture
) -> None:
    response = _network_response()
    monkeypatch.setattr(requests, "get", lambda *args, **kwargs: response)
    _discover(fake_s3, "IA_ASOS")
    caplog.clear()
    fake_s3.cache_read_error = _client_error("AccessDenied", 403)
    response._content = response.content.replace(b"KAAA", b"KBBB")
    assert list(_discover(fake_s3, "IA_ASOS").stations.station) == ["KBBB"]
    assert any(r.levelno >= logging.ERROR for r in caplog.records)
    fake_s3.cache_read_error = None
    monkeypatch.setattr(
        requests,
        "get",
        lambda url, **kwargs: _network_response() if "GA_ASOS" in url else _station_timeout(url),
    )
    result = _discover(fake_s3, "IA_ASOS", "GA_ASOS", now=NEXT_DAY)
    assert result.cached_networks == ("IA_ASOS",)
    assert list(result.stations.station) == ["KAAA"]
    assert list(result.stations.state) == ["GA"]


def test_fallback_does_not_require_cache_write_access(
    monkeypatch: pytest.MonkeyPatch, fake_s3: FakeS3, caplog: pytest.LogCaptureFixture
) -> None:
    monkeypatch.setattr(requests, "get", lambda *args, **kwargs: _network_response())
    _discover(fake_s3, "IA_ASOS")
    fake_s3.cache_write_error = _client_error("AccessDenied", 403)
    monkeypatch.setattr(requests, "get", _station_timeout)
    result = _discover(fake_s3, "IA_ASOS", now=NEXT_DAY)
    assert result.cached_networks == ("IA_ASOS",)
    assert list(result.stations.station) == ["KAAA"]
    assert not any(r.levelno >= logging.ERROR for r in caplog.records)


def test_inactive_networks_do_not_fail_first_or_later_updates(
    monkeypatch: pytest.MonkeyPatch, fake_s3: FakeS3, caplog: pytest.LogCaptureFixture
) -> None:
    _disable_retry_waits(monkeypatch)
    networks = ["IA_ASOS", "CA_NL_ASOS", "NZ__ASOS", "ZZ_ASOS"]
    monkeypatch.setattr("asos_parquet.config.get_all_network_ids", lambda: networks)
    recording = _fake_fetch(monkeypatch, _observations(_recent()))

    def get(url: str, **kwargs: Any) -> requests.Response:
        response = _network_response()
        if "ZZ_ASOS" in url:
            response._content = response.content.replace(b"true", b"false").replace(
                b"KAAA", b"KBBB"
            )
        elif "IA_ASOS" not in url:
            response._content = b'{"type":"FeatureCollection","features":[],"count":0}'
        return response

    monkeypatch.setattr(requests, "get", get)
    for day in (0, 1, 9):
        now = NOW + pd.Timedelta(days=day)
        recording.responses = [_observations((now - pd.Timedelta(hours=1)).isoformat())]
        assert modal_app._update_asos_data_impl(now=now)["status"] == "success"
        assert recording.calls[-1][0] == ["KAAA"]
        assert not any(r.levelno >= logging.ERROR for r in caplog.records)
    monkeypatch.setattr(requests, "get", _station_timeout)
    result = _discover(fake_s3, *networks)
    assert set(result.cached_networks) == set(networks)
    assert not result.failed_networks
    assert list(result.stations.station) == ["KAAA"]


@pytest.mark.parametrize("offline", [False, True])
def test_timeout_after_confirmed_inactivity_degrades_without_losing_live_stations(
    monkeypatch: pytest.MonkeyPatch,
    fake_s3: FakeS3,
    caplog: pytest.LogCaptureFixture,
    offline: bool,
) -> None:
    _disable_retry_waits(monkeypatch)
    networks = ["IA_ASOS", "ZZ_ASOS"]
    monkeypatch.setattr("asos_parquet.config.get_all_network_ids", lambda: networks)
    recording = _fake_fetch(monkeypatch, _observations(_recent()))
    timeout = False

    def get(url: str, **kwargs: Any) -> requests.Response:
        response = _network_response()
        if "ZZ_ASOS" in url:
            if timeout:
                raise requests.Timeout()
            response._content = (
                response.content.replace(b"true", b"false").replace(b"KAAA", b"KBBB")
                if offline
                else b'{"features":[]}'
            )
        return response

    monkeypatch.setattr(requests, "get", get)
    modal_app._update_asos_data_impl(now=NOW)
    timeout = True
    caplog.clear()
    recording.responses = [_observations("2026-09-29T11:34:00Z")]
    result = modal_app._update_asos_data_impl(now=NEXT_DAY)
    assert result["status"] == "degraded"
    assert recording.calls[-1][0] == ["KAAA"]
    assert max(r.levelno for r in caplog.records) == logging.WARNING


@pytest.mark.parametrize("with_inactive", [False, True])
def test_active_network_timeout_without_a_record_still_fails(
    monkeypatch: pytest.MonkeyPatch, fake_s3: FakeS3, with_inactive: bool
) -> None:
    networks = ["IA_ASOS"]
    if with_inactive:
        response = _network_response()
        response._content = b'{"features":[]}'
        monkeypatch.setattr(requests, "get", lambda *args, **kwargs: response)
        _discover(fake_s3, "ZZ_ASOS")
        networks.append("ZZ_ASOS")
    monkeypatch.setattr(requests, "get", _station_timeout)
    result = _discover(fake_s3, *networks, now=NEXT_DAY)
    assert result.failed_networks == ("IA_ASOS",)


@pytest.mark.parametrize("body", [b"{}", b'{"features":{}}', b'{"features":""}'])
def test_malformed_features_cannot_pass_as_an_inactive_network(
    monkeypatch: pytest.MonkeyPatch, fake_s3: FakeS3, body: bytes
) -> None:
    response = _network_response()
    response._content = body
    monkeypatch.setattr(requests, "get", lambda *args, **kwargs: response)
    assert _discover(fake_s3, "IA_ASOS").failed_networks == ("IA_ASOS",)


@pytest.mark.parametrize("offline", [False, True])
@pytest.mark.parametrize("missing", ["at", "county"])
def test_inactive_response_cannot_replace_a_damaged_station_list(
    monkeypatch: pytest.MonkeyPatch, fake_s3: FakeS3, offline: bool, missing: str
) -> None:
    response = _network_response()
    monkeypatch.setattr(requests, "get", lambda *args, **kwargs: response)
    _discover(fake_s3, "IA_ASOS")
    assert fake_s3.cache
    data = json.loads(fake_s3.cache)
    if missing == "at":
        del data["IA_ASOS"]["at"]
    else:
        del data["IA_ASOS"]["rows"][0]["county"]
    fake_s3.cache = json.dumps(data).encode()

    response._content = (
        response.content.replace(b"true", b"false") if offline else b'{"features":[]}'
    )
    inactive = _discover(fake_s3, "IA_ASOS")
    monkeypatch.setattr(requests, "get", _station_timeout)
    assert _discover(fake_s3, "IA_ASOS").failed_networks == ("IA_ASOS",)
    assert inactive.failed_networks == ("IA_ASOS",)

    monkeypatch.setattr(requests, "get", lambda *args, **kwargs: _network_response())
    _discover(fake_s3, "IA_ASOS")
    monkeypatch.setattr(requests, "get", _station_timeout)
    assert list(_discover(fake_s3, "IA_ASOS").stations.station) == ["KAAA"]


def test_failed_cache_body_read_cannot_erase_saved_stations(
    monkeypatch: pytest.MonkeyPatch, fake_s3: FakeS3
) -> None:
    response = _network_response()
    monkeypatch.setattr(requests, "get", lambda *args, **kwargs: response)
    _discover(fake_s3, "IA_ASOS")
    get_object = fake_s3.get_object

    def interrupted(**kwargs: Any) -> dict[str, Any]:
        result = get_object(**kwargs)
        result["Body"].close()
        return result

    response._content = b'{"features":[]}'
    with monkeypatch.context() as patch:
        patch.setattr(fake_s3, "get_object", interrupted)
        _discover(fake_s3, "IA_ASOS")

    monkeypatch.setattr(requests, "get", _station_timeout)
    assert list(_discover(fake_s3, "IA_ASOS", now=NEXT_DAY).stations.station) == ["KAAA"]


def _lookups(
    monkeypatch: pytest.MonkeyPatch, stations_by_network: dict[str, str | None]
) -> list[str]:
    """Serve one station per network (None times out); returns the networks looked up."""
    calls: list[str] = []

    def get(url: str, **kwargs: Any) -> requests.Response:
        network = next(n for n in stations_by_network if f"/{n}." in url)
        calls.append(network)
        sid = stations_by_network[network]
        if sid is None:
            raise requests.Timeout()
        response = _network_response()
        response._content = response.content.replace(b"KAAA", sid.encode())
        return response

    monkeypatch.setattr(requests, "get", get)
    return calls


def _saved_at(s3: FakeS3) -> dict[str, pd.Timestamp]:
    assert s3.cache
    return {network: pd.Timestamp(e["at"]) for network, e in json.loads(s3.cache).items()}


def test_current_station_lists_are_reused_as_a_normal_run(
    monkeypatch: pytest.MonkeyPatch, fake_s3: FakeS3, caplog: pytest.LogCaptureFixture
) -> None:
    monkeypatch.setattr("asos_parquet.config.get_all_network_ids", lambda: ["IA_ASOS", "GA_ASOS"])
    recording = _fake_fetch(monkeypatch, _observations(_recent()))
    _lookups(monkeypatch, {"IA_ASOS": "KAAA", "GA_ASOS": "KBBB"})
    modal_app._update_asos_data_impl(now=NOW)
    # The daily reconciliation may publish newer metadata than the saved list.
    base = fake_s3.put_frame()
    base["name"] = "Updated"
    buffer = io.BytesIO()
    base.to_parquet(buffer, index=False, write_covering_bbox=True)
    fake_s3.replace(buffer.getvalue())
    caplog.clear()

    calls = _lookups(monkeypatch, {"IA_ASOS": None, "GA_ASOS": None})
    later = NOW + pd.Timedelta(minutes=30)
    recording.responses = [_observations(NOW.isoformat())]
    result = modal_app._update_asos_data_impl(now=later)

    assert calls == []
    assert result["status"] == "success"
    assert not any(r.levelno >= logging.WARNING for r in caplog.records)
    assert len(recording.calls) == 2
    assert set(recording.calls[-1][0]) == {"KAAA", "KBBB"}
    assert NOW in _valid(fake_s3.put_frame())
    assert set(fake_s3.put_frame()["name"]) == {"Updated"}
    assert set(_saved_at(fake_s3).values()) == {NOW}


def test_network_without_a_saved_list_is_looked_up_immediately(
    monkeypatch: pytest.MonkeyPatch, fake_s3: FakeS3
) -> None:
    calls = _lookups(monkeypatch, {"IA_ASOS": "KAAA", "GA_ASOS": "KBBB"})
    _discover(fake_s3, "IA_ASOS")
    result = _discover(fake_s3, "IA_ASOS", "GA_ASOS", now=NOW + pd.Timedelta(minutes=30))
    assert calls == ["IA_ASOS", "GA_ASOS"]
    assert result.reused_networks == ("IA_ASOS",)
    assert set(result.stations.station) == {"KAAA", "KBBB"}


def test_failed_refresh_keeps_the_old_list_and_retries_next_run(
    monkeypatch: pytest.MonkeyPatch, fake_s3: FakeS3
) -> None:
    _disable_retry_waits(monkeypatch)
    monkeypatch.setattr("asos_parquet.config.get_all_network_ids", lambda: ["IA_ASOS"])
    recording = _fake_fetch(monkeypatch, _observations(_recent()))
    _lookups(monkeypatch, {"IA_ASOS": "KAAA"})
    modal_app._update_asos_data_impl(now=NOW)

    _lookups(monkeypatch, {"IA_ASOS": None})
    recording.responses = [_observations("2026-09-29T11:34:00Z")]
    assert modal_app._update_asos_data_impl(now=NEXT_DAY)["status"] == "degraded"
    assert recording.calls[-1][0] == ["KAAA"]
    assert _saved_at(fake_s3) == {"IA_ASOS": NOW}

    calls = _lookups(monkeypatch, {"IA_ASOS": "KBBB"})
    next_run = NEXT_DAY + pd.Timedelta(minutes=30)
    assert modal_app._update_asos_data_impl(now=next_run)["status"] == "success"
    assert calls == ["IA_ASOS"]
    assert recording.calls[-1][0] == ["KBBB"]
    assert _saved_at(fake_s3) == {"IA_ASOS": next_run}


def test_lists_saved_together_refresh_once_a_day_across_runs(
    monkeypatch: pytest.MonkeyPatch, fake_s3: FakeS3, update_path: bool
) -> None:
    if not update_path:
        pytest.skip("discovery does not depend on the publisher")
    networks = get_all_network_ids()[:8]
    ids = {network: f"K{i:03}" for i, network in enumerate(networks)}
    calls = _lookups(monkeypatch, ids)
    _discover(fake_s3, *networks)
    assert sorted(calls) == sorted(networks)

    per_run = []
    refreshed: list[str] = []
    for run in range(1, 49):
        calls.clear()
        result = _discover(fake_s3, *networks, now=NOW + run * pd.Timedelta(minutes=30))
        assert len(result.stations) == len(networks)
        per_run.append(len(calls))
        refreshed += calls
    assert sorted(refreshed) == sorted(networks)
    assert max(per_run) == 1


def test_station_that_moved_networks_comes_from_the_newest_saved_list(
    monkeypatch: pytest.MonkeyPatch, fake_s3: FakeS3
) -> None:
    calls = _lookups(monkeypatch, {"IA_ASOS": "KAAA", "GA_ASOS": "KAAA"})
    _discover(fake_s3, "IA_ASOS")
    _discover(fake_s3, "IA_ASOS", "GA_ASOS", now=NOW + pd.Timedelta(minutes=30))
    calls.clear()
    result = _discover(fake_s3, "IA_ASOS", "GA_ASOS", now=NOW + pd.Timedelta(hours=1))
    assert calls == []
    assert list(result.stations.state) == ["GA"]


def test_daily_reconciliation_prefers_live_stations_without_replacing_saved_lists(
    monkeypatch: pytest.MonkeyPatch, fake_s3: FakeS3
) -> None:
    monkeypatch.setattr("asos_parquet.config.get_all_network_ids", lambda: ["IA_ASOS"])
    recording = _fake_fetch(monkeypatch, _observations(_recent()))
    _lookups(monkeypatch, {"IA_ASOS": "KAAA"})
    modal_app._update_asos_data_impl(now=NOW)

    calls = _lookups(monkeypatch, {"IA_ASOS": "KBBB"})
    saved = fake_s3.cache
    result = modal_app._reconcile_asos_data_impl(None, False, now=NOW)
    assert result["status"] == "success"
    assert calls == ["IA_ASOS"]
    assert "KBBB" in recording.calls[-1][0]
    assert fake_s3.cache == saved


def test_daily_timeout_keeps_saved_station_absent_from_partition(
    monkeypatch: pytest.MonkeyPatch, fake_s3: FakeS3
) -> None:
    _disable_retry_waits(monkeypatch)
    monkeypatch.setattr("asos_parquet.config.get_all_network_ids", lambda: ["IA_ASOS", "GA_ASOS"])
    recording = _fake_fetch(monkeypatch, _observations(_recent()))
    _lookups(monkeypatch, {"IA_ASOS": "KAAA", "GA_ASOS": "KBBB"})
    modal_app._update_asos_data_impl(now=NOW)

    _lookups(monkeypatch, {"IA_ASOS": "KAAA", "GA_ASOS": None})
    recording.responses = [_observations(_recent(), station="KBBB")]
    result = modal_app._reconcile_asos_data_impl(None, False, now=NEXT_DAY)

    assert result["status"] == "degraded"
    assert set(recording.calls[-1][0]) == {"KAAA", "KBBB"}
    assert "KBBB" in set(fake_s3.put_frame()["station"])


@pytest.mark.parametrize("missing_flag", [False, True])
def test_daily_malformed_offline_row_does_not_hide_new_station(
    monkeypatch: pytest.MonkeyPatch, fake_s3: FakeS3, missing_flag: bool
) -> None:
    monkeypatch.setattr("asos_parquet.config.get_all_network_ids", lambda: ["IA_ASOS"])
    response = _network_response()
    offline, new = (response.json()["features"][0] for _ in range(2))
    offline["properties"].update(online=False, sname="")
    if missing_flag:
        del offline["properties"]["online"]
    new["properties"]["sid"] = "KNEW"
    response._content = json.dumps({"features": [offline, new]}).encode()
    monkeypatch.setattr(requests, "get", lambda *args, **kwargs: response)
    recording = _fake_fetch(monkeypatch, _observations(_recent(), station="KNEW"))

    result = modal_app._reconcile_asos_data_impl(None, False, now=NOW)

    assert result["status"] == "success"
    assert "KNEW" in recording.calls[0][0]
    assert "KNEW" in set(fake_s3.put_frame()["station"])


def test_daily_list_shrinking_by_over_half_still_includes_new_station(
    monkeypatch: pytest.MonkeyPatch, fake_s3: FakeS3
) -> None:
    monkeypatch.setattr("asos_parquet.config.get_all_network_ids", lambda: ["IA_ASOS"])
    response = _network_response()
    features = [response.json()["features"][0] for _ in range(3)]
    for feature, sid in zip(features, ["KAAA", "KBBB", "KCCC"], strict=True):
        feature["properties"]["sid"] = sid
    response._content = json.dumps({"features": features}).encode()
    monkeypatch.setattr(requests, "get", lambda *args, **kwargs: response)
    _discover(fake_s3, "IA_ASOS")
    _lookups(monkeypatch, {"IA_ASOS": "KNEW"})
    recording = _fake_fetch(monkeypatch, _observations(_recent(), station="KNEW"))

    result = modal_app._reconcile_asos_data_impl(None, False, now=NOW)

    assert result["status"] == "success"
    assert set(recording.calls[0][0]) == {"KAAA", "KNEW"}
    assert "KNEW" in set(fake_s3.put_frame()["station"])


def test_daily_rebase_accepts_list_saved_since_start_without_age_alert(
    monkeypatch: pytest.MonkeyPatch, fake_s3: FakeS3, caplog: pytest.LogCaptureFixture
) -> None:
    _disable_retry_waits(monkeypatch)
    monkeypatch.setattr("asos_parquet.config.get_all_network_ids", lambda: ["IA_ASOS"])
    later = NOW + pd.Timedelta(minutes=15)
    monkeypatch.setattr(modal_app, "_utc_now", lambda now: later if now is None else now)
    fake_s3.concurrent_bodies = [fake_s3.body]
    _lookups(monkeypatch, {"IA_ASOS": "KAAA"})
    _discover(fake_s3, "IA_ASOS", now=later)

    def get(url: str, **kwargs: Any) -> requests.Response:
        if fake_s3.puts:
            raise requests.Timeout()
        return _network_response()

    monkeypatch.setattr(requests, "get", get)
    _fake_fetch(monkeypatch, _observations(_recent()))
    result = modal_app._reconcile_asos_data_impl(None, False, now=NOW)

    assert result["status"] == "degraded"
    assert not any(
        r.name == "asos_parquet.station_cache" and r.levelno >= logging.ERROR
        for r in caplog.records
    )


def test_manual_timeout_refuses_even_a_current_saved_list(
    monkeypatch: pytest.MonkeyPatch, fake_s3: FakeS3
) -> None:
    monkeypatch.setattr("asos_parquet.config.get_all_network_ids", lambda: ["IA_ASOS"])
    _lookups(monkeypatch, {"IA_ASOS": "KAAA"})
    _discover(fake_s3, "IA_ASOS")
    _lookups(monkeypatch, {"IA_ASOS": None})
    recording = _fake_fetch(monkeypatch, _observations(_recent()))

    with pytest.raises(IncompleteFetchError):
        _manual()

    assert not recording.calls
    assert not fake_s3.puts


def test_shorter_list_is_looked_up_each_run_until_two_lookups_agree(
    monkeypatch: pytest.MonkeyPatch, fake_s3: FakeS3
) -> None:
    ids = ["KAAA", "KAAB", "KAAC", "KAAD"]
    served = ids

    def get(url: str, **kwargs: Any) -> requests.Response:
        response = _network_response()
        features = []
        for sid in served:
            feature = response.json()["features"][0]
            feature["properties"]["sid"] = sid
            features.append(feature)
        response._content = json.dumps({"features": features}).encode()
        return response

    monkeypatch.setattr(requests, "get", get)
    _discover(fake_s3, "IA_ASOS")
    looked_up = []
    for run, served in enumerate([ids[:2], ids[:3], ids[:3], ids]):
        result = _discover(fake_s3, "IA_ASOS", now=NEXT_DAY + run * pd.Timedelta(minutes=30))
        looked_up.append(not result.reused_networks)
        assert list(result.stations.station) == (served if looked_up[-1] else ids[:3])
    # 2 is fewer than 4, 3 disagrees with 2, 3 agrees with 3, so the last run reuses it.
    assert looked_up == [True, True, True, False]


@pytest.mark.parametrize("newest_is_live", [True, False])
def test_offline_row_in_a_newer_list_does_not_hide_an_online_station(
    monkeypatch: pytest.MonkeyPatch, fake_s3: FakeS3, newest_is_live: bool
) -> None:
    offline = _network_response()
    data = offline.json()
    data["features"].append(_network_response().json()["features"][0])
    data["features"][0]["properties"]["online"] = False
    data["features"][1]["properties"]["sid"] = "KBBB"
    offline._content = json.dumps(data).encode()
    monkeypatch.setattr(
        requests, "get", lambda url, **kwargs: offline if "IA_ASOS" in url else _network_response()
    )
    _discover(fake_s3, "GA_ASOS")
    later = NOW + pd.Timedelta(minutes=30)
    result = _discover(fake_s3, "GA_ASOS", "IA_ASOS", now=later)
    if not newest_is_live:
        result = _discover(fake_s3, "GA_ASOS", "IA_ASOS", now=later + pd.Timedelta(minutes=30))
        assert result.reused_networks == ("GA_ASOS", "IA_ASOS")
    assert set(result.stations.station) == {"KAAA", "KBBB"}


def test_confirmed_empty_network_is_not_looked_up_every_run(
    monkeypatch: pytest.MonkeyPatch, fake_s3: FakeS3
) -> None:
    response = _network_response()
    response._content = b'{"features":[]}'
    monkeypatch.setattr(requests, "get", lambda *args, **kwargs: response)
    _discover(fake_s3, "NZ__ASOS")
    result = _discover(fake_s3, "NZ__ASOS", now=NOW + pd.Timedelta(minutes=30))
    assert result.reused_networks == ("NZ__ASOS",)
