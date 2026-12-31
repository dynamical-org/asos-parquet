"""Saved IEM station lists for scheduled publishers, each refreshed about daily."""

import json
import logging
import math
from typing import Any

import pandas as pd
from botocore.exceptions import ClientError

logger = logging.getLogger(__name__)


def _online_ids(frame: pd.DataFrame) -> set[str]:
    return set() if frame.empty else set(frame.loc[frame["online"], "station"])


def _validate(frame: pd.DataFrame) -> None:
    if frame["online"].dtype != bool:
        raise ValueError("invalid online flags")
    for column in ("station", "name"):
        if not frame[column].map(lambda x: isinstance(x, str) and bool(x.strip())).all():
            raise ValueError(f"invalid {column}")
    for column in ("state", "country", "county", "wfo", "tzname", "archive_begin", "archive_end"):
        if not frame[column].dropna().map(lambda x: isinstance(x, str)).all():
            raise ValueError(f"invalid {column}")
    for column, limit in (("longitude", 180), ("latitude", 90)):
        if not frame[column].between(-limit, limit).fillna(False).all():
            raise ValueError(f"invalid {column}")
    if not frame["elevation"].dropna().map(math.isfinite).all():
        raise ValueError("invalid elevation")


class StationCache:
    """At most one conditional S3 write per discovery, independent timestamps per network.

    In fallback-only mode every network gets a live lookup and the saved lists stay read-only.
    """

    def __init__(
        self, s3: Any, bucket: str, prefix: str, now: pd.Timestamp, *, fallback_only: bool = False
    ) -> None:
        self.s3 = s3
        self.location = {"Bucket": bucket, "Key": f"{prefix}/_stations/v1.json"}
        self.now = now
        self.fallback_only = fallback_only
        self.entries: dict[str, Any] = {}
        self.condition: dict[str, str] = {}
        self.dirty = False

    def load(self) -> None:
        try:
            response = self.s3.get_object(**self.location)
            entries = json.loads(response["Body"].read())
            if not isinstance(entries, dict):
                raise ValueError("invalid station cache")
            self.condition = {"IfMatch": response["ETag"]}
            self.entries = entries
        except ClientError as error:
            if error.response["Error"]["Code"] in ("NoSuchKey", "404", "NotFound", "AccessDenied"):
                self.condition = {"IfNoneMatch": "*"}
            else:
                logger.exception("Cannot read station cache")
        except Exception:
            logger.exception("Cannot load station cache")

    def _saved(self, network: str) -> tuple[pd.DataFrame, pd.Timedelta]:
        entry = self.entries[network]
        age = self.now - pd.Timestamp(entry["at"])
        if pd.isna(age):
            raise ValueError("missing timestamp")
        if entry["rows"] == [] and entry.get("confirmed_empty") is True:
            return pd.DataFrame(), age
        frame = pd.DataFrame(entry["rows"])
        _validate(frame)
        if not frame["online"].any():
            raise ValueError("no cached online stations")
        return frame, age

    def remember(self, network: str, frame: pd.DataFrame) -> None:
        if not frame.empty:
            _validate(frame)
        ids = _online_ids(frame)
        online = len(ids)
        previous_ids: set[str] = set()
        try:
            saved, _ = self._saved(network)
        except Exception:
            # Only live online stations can replace an unreadable entry.
            if not online and network in self.entries:
                raise
        else:
            previous_ids = _online_ids(saved)
        previous = len(previous_ids)
        if 2 * online < previous:
            logger.error("%s dropped from %d to %d online stations", network, previous, online)
            raise ValueError("lost more than half the online stations")
        if self.fallback_only:
            return  # Daily reconciliation validates live lists but leaves refreshes to updates.
        entry: dict[str, Any] = {"at": self.now.isoformat()}
        if online:
            entry["rows"] = json.loads(frame.to_json(orient="records", double_precision=15))
        else:
            entry.update(confirmed_empty=True, rows=[])
        rechecking = previous_ids and self.entries[network].get("recheck")
        if online < previous or (rechecking and ids != previous_ids):
            logger.warning(
                "%s went from %d to %d online stations; checking again next run",
                network,
                previous,
                online,
            )
            entry["recheck"] = True
        self.entries[network] = entry
        self.dirty = True

    def reuse(
        self, network: str, refresh_at: pd.Timedelta
    ) -> tuple[pd.DataFrame, pd.Timedelta] | None:
        """The saved list and its age, or None once a live lookup is due.

        A list is due from ``refresh_at`` (time after 00:00 UTC) each day until a
        lookup succeeds. Missing, damaged and future-dated entries are always due, and
        so is a list that lost online stations until two lookups in a row agree.
        """
        if self.fallback_only:
            return None
        try:
            frame, age = self._saved(network)
        except Exception:
            return None  # fallback() reports it if the live lookup fails too
        if self.entries[network].get("recheck"):
            return None
        last_due = (self.now - refresh_at).floor("D") + refresh_at
        if age < pd.Timedelta(0) or age > self.now - last_due:
            return None
        return frame, age

    def fallback(self, network: str) -> tuple[pd.DataFrame, pd.Timedelta] | None:
        """The saved list and its age after a failed lookup, however old it is."""
        try:
            frame, age = self._saved(network)
        except Exception as error:
            logger.error("No usable station cache for %s: %s", network, error)
            return None
        log = logger.warning if pd.Timedelta(0) <= age <= pd.Timedelta(days=2) else logger.error
        log("Refresh failed; using cached stations for %s, age %s", network, age)
        return frame, age

    def save(self) -> None:
        if not self.dirty or not self.condition:
            return
        try:
            self.s3.put_object(
                **self.location, **self.condition, Body=json.dumps(self.entries).encode()
            )
        except Exception:
            logger.exception("Could not refresh station cache")
