"""Last successful IEM station lists for the twice-hourly publisher."""

import json
import logging
import math
from typing import Any

import pandas as pd
from botocore.exceptions import ClientError

logger = logging.getLogger(__name__)


def _validate(frame: pd.DataFrame) -> None:
    if frame.empty or not frame["online"].map(lambda x: isinstance(x, bool)).all():
        raise ValueError("empty list or invalid online flags")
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
    """One conditional S3 write per discovery, independent timestamps per network."""

    def __init__(self, s3: Any, bucket: str, prefix: str, now: pd.Timestamp) -> None:
        self.s3 = s3
        self.location = {"Bucket": bucket, "Key": f"{prefix}/_stations/v1.json"}
        self.now = now
        self.entries: dict[str, Any] = {}
        self.condition: dict[str, str] = {}
        self.dirty = False

    def load(self) -> None:
        try:
            response = self.s3.get_object(**self.location)
            self.condition = {"IfMatch": response["ETag"]}
            entries = json.loads(response["Body"].read())
            if not isinstance(entries, dict):
                raise ValueError("invalid station cache")
            self.entries = entries
        except ClientError as error:
            if error.response["Error"]["Code"] in ("NoSuchKey", "404", "NotFound", "AccessDenied"):
                self.condition = {"IfNoneMatch": "*"}
            else:
                logger.exception("Cannot read station cache")
        except Exception:
            logger.exception("Cannot load station cache")

    def remember(self, network: str, frame: pd.DataFrame) -> None:
        _validate(frame)
        # Compare usable IDs, not feature counts. Old entries can include offline rows.
        online = frame.loc[frame["online"], "station"].nunique()
        try:
            previous = {
                row["station"] for row in self.entries[network]["rows"] if row["online"] is True
            }
        except (KeyError, TypeError):
            previous = set()
        if 2 * online < len(previous):
            logger.error("%s dropped from %d to %d online stations", network, len(previous), online)
            raise ValueError("lost more than half the online stations")
        if not online:
            raise ValueError("no online stations")
        self.entries[network] = {
            "at": self.now.isoformat(),
            "rows": json.loads(frame.to_json(orient="records", double_precision=15)),
        }
        self.dirty = True

    def fallback(self, network: str) -> pd.DataFrame | None:
        try:
            entry = self.entries[network]
            age = self.now - pd.Timestamp(entry["at"])
            if pd.isna(age):
                raise ValueError("missing timestamp")
            frame = pd.DataFrame(entry["rows"])
            _validate(frame)
            if not frame["online"].any():
                raise ValueError("no cached online stations")
        except Exception as error:
            logger.error("No usable station cache for %s: %s", network, error)
            return None
        log = logger.warning if pd.Timedelta(0) <= age <= pd.Timedelta(days=7) else logger.error
        log("Using cached stations for %s, age %s", network, age)
        return frame

    def save(self) -> None:
        if not self.dirty or not self.condition:
            return
        try:
            self.s3.put_object(
                **self.location, **self.condition, Body=json.dumps(self.entries).encode()
            )
        except Exception:
            logger.exception("Could not refresh station cache")
