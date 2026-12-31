"""Station metadata fetching from Iowa Mesonet."""

import logging
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass
from typing import Any, cast

import pandas as pd
import requests

from .config import (
    MAX_CONCURRENT_REQUESTS,
    NETWORK_METADATA_URL,
    REQUEST_TIMEOUT,
    get_all_network_ids,
)
from .fetch import IEM_MIN_REQUEST_INTERVAL, RequestPacer
from .retry import RetryableResponse, RetryPolicy, call_with_retry
from .station_cache import StationCache

logger = logging.getLogger(__name__)

# Spaces metadata *retries* (first attempts stay unpaced) across all workers.
METADATA_RETRY_PACER = RequestPacer(IEM_MIN_REQUEST_INTERVAL)


@dataclass(frozen=True)
class StationFetchResult:
    """Station metadata plus the networks whose metadata could not be fetched."""

    stations: pd.DataFrame
    failed_networks: tuple[str, ...]
    cached_networks: tuple[str, ...] = ()  # lookup failed; the saved list was used instead
    reused_networks: tuple[str, ...] = ()  # saved list still current; no lookup
    cached_ids: frozenset[str] = frozenset()


def _parse_network_id(network_id: str) -> tuple[str, str]:
    """Derive region_code and country from a network ID string.

    Args:
        network_id: Network ID (e.g. "CA_ASOS", "AU__ASOS", "CA_AB_ASOS")

    Returns:
        Tuple of (region_code, country)
    """
    # Strip _ASOS suffix, then strip trailing underscores
    region_code = network_id.removesuffix("_ASOS").rstrip("_")
    # Determine country from pattern
    if "__ASOS" in network_id:
        # International: "AU__ASOS" -> country="AU"
        country = region_code
    elif network_id.startswith("CA_") and len(region_code) > 2:
        # Canadian province: "CA_AB_ASOS" -> country="CA"
        country = "CA"
    else:
        # US state: "CA_ASOS" -> country="US"
        country = "US"
    return region_code, country


def _get_network_json(url: str, network_id: str, policy: RetryPolicy) -> dict[str, Any]:
    """GET one network's GeoJSON under a bounded RetryPolicy.

    A 200 whose body is not JSON may be truncated, so it is retried; valid
    JSON with an unexpected schema fails later, in parsing, without retry.
    """

    def attempt(timeout: tuple[float, float]) -> dict[str, Any]:
        response = requests.get(url, timeout=timeout)
        response.raise_for_status()
        try:
            return cast(dict[str, Any], response.json())
        except ValueError as e:  # requests.JSONDecodeError is a ValueError
            raise RetryableResponse(f"invalid JSON ({type(e).__name__})") from e

    return call_with_retry(
        attempt, label=f"network {network_id}", policy=policy, pacer=METADATA_RETRY_PACER
    )


def fetch_network_stations(
    network_id: str, *, retry_policy: RetryPolicy | None = None, require_online_flag: bool = False
) -> pd.DataFrame:
    """Fetch station metadata for a single ASOS network.

    Args:
        network_id: Network ID string (e.g. 'CA_ASOS', 'AU__ASOS', 'CA_AB_ASOS')
        retry_policy: Opt-in bounded retries (see retry.py); None keeps one plain GET

    Returns:
        DataFrame with station metadata including coordinates and archive dates
    """
    url = NETWORK_METADATA_URL.format(network_id=network_id)
    if retry_policy is None:
        response = requests.get(url, timeout=REQUEST_TIMEOUT)
        response.raise_for_status()
        data = response.json()
    else:
        data = _get_network_json(url, network_id, retry_policy)

    region_code, country = _parse_network_id(network_id)

    if require_online_flag and not isinstance(data["features"], list):
        raise ValueError("expected a station feature array")

    rows = []
    for feature in data["features"]:
        props = feature["properties"]
        coords = feature["geometry"]["coordinates"]

        rows.append(
            {
                "station": props["sid"],
                "name": props["sname"],
                "longitude": coords[0],
                "latitude": coords[1],
                "elevation": props.get("elevation"),
                "state": region_code,
                "country": country,
                "county": props.get("county", ""),
                "wfo": props.get("wfo", ""),
                "tzname": props.get("tzname", ""),
                "archive_begin": props.get("archive_begin"),
                "archive_end": props.get("archive_end"),
                "online": props["online"] if require_online_flag else props.get("online", False),
            }
        )

    return pd.DataFrame(rows)


def fetch_all_stations(
    networks: list[str] | None = None,
    online_only: bool = False,
) -> pd.DataFrame:
    """Fetch station metadata for ASOS networks.

    Networks that fail to fetch are logged and skipped; use
    fetch_all_stations_result to find out which ones.

    Args:
        networks: List of network ID strings to fetch. Defaults to US-only networks.
        online_only: If True, only return currently online stations.

    Returns:
        DataFrame with all station metadata
    """
    return fetch_all_stations_result(networks=networks, online_only=online_only).stations


def fetch_all_stations_result(
    networks: list[str] | None = None,
    online_only: bool = False,
    *,
    retry_policy: RetryPolicy | None = None,
    cache: StationCache | None = None,
    fallback_only: bool = False,
) -> StationFetchResult:
    """Fetch station metadata for ASOS networks, reporting failed networks.

    Args:
        networks: List of network ID strings to fetch. Defaults to US-only networks.
        online_only: If True, only return currently online stations.
        retry_policy: Opt-in bounded per-network retries; None keeps one plain GET
        cache: Optional saved lists for scheduled lookups.
        fallback_only: Daily reconciliation uses the cache only after a failed lookup.
            Twice-hourly updates also reuse current lists and refresh those due.

    Returns:
        StationFetchResult with all station metadata and the failed network IDs
    """
    if networks is None:
        networks = get_all_network_ids()

    saved: dict[str, tuple[pd.DataFrame, pd.Timedelta]] = {}
    if cache is not None:
        cache.load()
    refresh_cache = None if fallback_only else cache
    if refresh_cache is not None:
        # Spread the refreshes evenly over the day by position in the network list.
        for index, network_id in enumerate(networks):
            entry = refresh_cache.reuse(network_id, pd.Timedelta(days=1) * index / len(networks))
            if entry is not None:
                saved[network_id] = entry
        logger.info(f"Reusing {len(saved)} saved station lists, {len(networks) - len(saved)} due")
    reused = tuple(sorted(saved))
    cached_networks: list[str] = []
    all_stations: list[pd.DataFrame] = []
    failed_networks: list[str] = []

    # Only the opt-in path passes the new keyword down.
    network_kwargs: dict[str, Any] = (
        {"retry_policy": retry_policy} if retry_policy is not None else {}
    )
    if refresh_cache is not None:
        network_kwargs["require_online_flag"] = True
    with ThreadPoolExecutor(max_workers=MAX_CONCURRENT_REQUESTS * 2) as executor:
        futures = {
            executor.submit(fetch_network_stations, network_id, **network_kwargs): network_id
            for network_id in networks
            if network_id not in saved
        }
        for future in as_completed(futures):
            network_id = futures[future]
            try:
                df = future.result()
                if refresh_cache is not None:
                    refresh_cache.remember(network_id, df)
                if not df.empty:
                    all_stations.append(df)
            except Exception as e:
                logger.warning(f"failed to fetch {network_id} stations: {e}")
                fallback = cache.fallback(network_id) if cache is not None else None
                if fallback is None:
                    failed_networks.append(network_id)
                else:
                    saved[network_id] = fallback
                    cached_networks.append(network_id)

    if refresh_cache is not None:
        refresh_cache.save()

    def claimed(frame: pd.DataFrame) -> pd.Series:
        return frame.loc[frame["online"], "station"] if online_only else frame["station"]

    # A station may have moved networks since a list was saved: the newest list wins.
    seen_ids = {sid for frame in all_stations for sid in claimed(frame)} if saved else set()
    cached_ids: set[str] = set()
    for frame, _ in sorted(saved.values(), key=lambda entry: entry[1]):
        if frame.empty:
            continue
        frame = frame[~frame["station"].isin(seen_ids)]
        cached_ids.update(frame["station"])
        seen_ids.update(claimed(frame))
        all_stations.append(frame)

    failed = tuple(sorted(failed_networks))
    cached = tuple(sorted(cached_networks))
    if not all_stations:
        return StationFetchResult(pd.DataFrame(), failed, cached, reused)

    stations = pd.concat(all_stations, ignore_index=True)

    # Parse archive dates and ensure UTC timezone
    stations["archive_begin"] = pd.to_datetime(stations["archive_begin"], errors="coerce", utc=True)
    stations["archive_end"] = pd.to_datetime(
        stations["archive_end"].fillna(pd.Timestamp.now("UTC").strftime("%Y-%m-%d")),
        errors="coerce",
        utc=True,
    )

    if online_only:
        stations = stations[stations["online"] == True]  # noqa: E712

    return StationFetchResult(
        stations.sort_values(["state", "station"]).reset_index(drop=True),
        failed,
        cached,
        reused,
        frozenset(cached_ids),
    )


def get_stations_for_period(
    start_date: pd.Timestamp,
    end_date: pd.Timestamp,
    networks: list[str] | None = None,
) -> pd.DataFrame:
    """Get stations with data available in the given time period.

    Args:
        start_date: Start of period
        end_date: End of period
        networks: List of network ID strings. Defaults to US-only networks.

    Returns:
        DataFrame of stations with overlapping archive ranges
    """
    stations = fetch_all_stations(networks=networks)

    if stations.empty:
        return stations

    # Filter to stations with data in the requested period
    mask = (stations["archive_begin"] <= end_date) & (stations["archive_end"] >= start_date)
    return stations[mask].reset_index(drop=True)
