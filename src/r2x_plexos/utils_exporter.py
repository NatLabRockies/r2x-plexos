"""Utility functions for PLEXOS exporter."""

import csv
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

from infrasys import System
from infrasys.time_series_models import NonSequentialTimeSeries, SingleTimeSeries

from r2x_core import Ok, Result
from r2x_plexos.plugin_config import PLEXOSConfig


def get_component_category(component: Any) -> str | None:
    """Get the category of a component if it has one."""
    return component.category if hasattr(component, "category") else "-"


def get_output_directory(
    config: PLEXOSConfig,
    system: System,
    output_path: str | None = None,
) -> Path:
    """Get the output directory for time series CSV files."""
    if output_path:
        base_folder = Path(output_path)
        if not base_folder.exists():
            base_folder.mkdir(parents=True, exist_ok=True)
    else:
        base_folder = Path(config.timeseries_dir) if config.timeseries_dir else Path.cwd()
    datafiles_dir = base_folder / "Data"
    datafiles_dir.mkdir(parents=True, exist_ok=True)
    return datafiles_dir


def build_metadata_suffix(
    metadata: dict[str, Any],
    ordered_keys: tuple[str, ...] = ("model_name", "weather_year", "horizon_year"),
) -> str:
    """Build a deterministic suffix from metadata values using key priority order."""
    parts: list[str] = []
    seen: set[str] = set()
    for key in ordered_keys:
        raw_value = metadata.get(key)
        if raw_value is None:
            continue
        value = str(raw_value)
        if value and value not in seen:
            parts.append(value)
            seen.add(value)
    return "_".join(parts) if parts else "default"


def generate_csv_filename(
    field_name: str,
    component_class: str,
    metadata: dict[str, Any],
    suffix: str | None = None,
    *,
    time_series: SingleTimeSeries | NonSequentialTimeSeries | None = None,
) -> str:
    """Generate a CSV filename from the component, field and model metadata."""
    safe_field = field_name.replace(" ", "_").replace("/", "_")

    metadata_suffix = build_metadata_suffix(metadata)
    category_suffix = f"_{suffix}" if suffix else ""
    return f"{component_class}_{safe_field}_{metadata_suffix}{category_suffix}.csv"


def format_datetime(dt: datetime) -> str:
    """Format datetime for CSV export in ISO 8601 format."""
    return dt.isoformat()


def _calendar_month_timestamps(initial_timestamp: datetime, length: int) -> list[datetime]:
    """Build first-of-month timestamps starting from the initial timestamp's month."""
    timestamps: list[datetime] = []
    start_month_index = initial_timestamp.year * 12 + initial_timestamp.month - 1
    for offset in range(length):
        year, zero_based_month = divmod(start_month_index + offset, 12)
        timestamps.append(initial_timestamp.replace(year=year, month=zero_based_month + 1, day=1))
    return timestamps


def _in_year(timestamp: datetime, target_year: int | None) -> datetime:
    """Move a timestamp to the target year, clamping Feb 29 to Feb 28."""
    if target_year is None:
        return timestamp
    try:
        return timestamp.replace(year=target_year)
    except ValueError:
        return timestamp.replace(year=target_year, day=28)


def _comparable_timestamp(timestamp: datetime) -> tuple[datetime, timedelta | None]:
    """Treat explicit UTC and timezone-free UTC timestamps as equivalent."""
    offset = timestamp.utcoffset()
    return timestamp.replace(tzinfo=None), offset if offset else None


def _time_series_timestamps(
    ts: SingleTimeSeries | NonSequentialTimeSeries, target_year: int | None
) -> list[datetime]:
    if isinstance(ts, NonSequentialTimeSeries):
        return [_in_year(timestamp, target_year) for timestamp in ts.timestamps]
    initial = _in_year(ts.initial_timestamp, target_year)
    if ts.name == "hydro_budget" and ts.resolution == timedelta(days=30):
        return _calendar_month_timestamps(initial, len(ts.data))
    return [initial + i * ts.resolution for i in range(len(ts.data))]


def time_series_timestamps_match(
    first: SingleTimeSeries | NonSequentialTimeSeries,
    other: SingleTimeSeries | NonSequentialTimeSeries,
    target_year: int | None,
) -> bool:
    """Compare the timestamps that two series would write to the same CSV."""
    if first is other:
        return True
    if len(first.data) != len(other.data):
        return False
    if isinstance(first, SingleTimeSeries) and isinstance(other, SingleTimeSeries) and len(first.data) > 1:
        first_monthly = first.name == "hydro_budget" and first.resolution == timedelta(days=30)
        other_monthly = other.name == "hydro_budget" and other.resolution == timedelta(days=30)
        first_start = _in_year(first.initial_timestamp, target_year)
        other_start = _in_year(other.initial_timestamp, target_year)
        same_timezone = first_start.tzinfo == other_start.tzinfo or (
            first_start.tzinfo in (None, UTC) and other_start.tzinfo in (None, UTC)
        )
        if first_monthly == other_monthly and same_timezone:
            if first_monthly:
                first_start = first_start.replace(day=1)
                other_start = other_start.replace(day=1)
            return (
                _comparable_timestamp(first_start) == _comparable_timestamp(other_start)
                and first.resolution == other.resolution
            )
    return [_comparable_timestamp(t) for t in _time_series_timestamps(first, target_year)] == [
        _comparable_timestamp(t) for t in _time_series_timestamps(other, target_year)
    ]


def export_time_series_csv(
    filepath: Path,
    time_series_data: list[tuple[str, SingleTimeSeries | NonSequentialTimeSeries]],
    target_year: int | None = None,
) -> Result[None, Exception]:
    """Export time series to CSV in DateTime,Component format.

    A SingleTimeSeries is written at its fixed resolution. A NonSequentialTimeSeries
    (e.g. monthly prices) is written at its own timestamps, so each value holds until
    the next row and no finer resolution is implied.

    Parameters
    ----------
    filepath : Path
        Destination CSV file path.
    time_series_data : list[tuple[str, SingleTimeSeries | NonSequentialTimeSeries]]
        Pairs of (component_name, time_series) to export as columns.
    target_year : int | None, optional
        When provided, replaces the year component of every timestamp so that
        the exported CSV reflects the simulation horizon year instead of the
        underlying weather/source year stored in the time series.
    """
    if not time_series_data:
        raise ValueError("No time series data provided")

    _, first_ts = time_series_data[0]
    data_length = len(first_ts.data)
    column_names: set[str] = {"datetime"}

    for comp_name, ts in time_series_data:
        if comp_name.casefold() in column_names:
            raise ValueError(f"Duplicate time series column name: {comp_name}")
        column_names.add(comp_name.casefold())
        if len(ts.data) != data_length:
            raise ValueError(
                f"Time series length mismatch: {comp_name} has {len(ts.data)} points, expected {data_length}"
            )
        if not time_series_timestamps_match(first_ts, ts, target_year):
            raise ValueError(f"Time series timestamps differ: {comp_name} does not match the first column")

    datetime_values = _time_series_timestamps(first_ts, target_year)

    with open(filepath, "w", newline="") as csvfile:
        writer = csv.writer(csvfile)
        header = ["DateTime"] + [name for name, _ in time_series_data]
        writer.writerow(header)

        for i, dt in enumerate(datetime_values):
            row = [format_datetime(dt)] + [ts.data[i] for _, ts in time_series_data]
            writer.writerow(row)

    return Ok(None)


def get_hydro_budget_property_name(ts: Any) -> str:
    """Return the PLEXOS Max Energy property name inferred from resolution or time series length.

    Because all time series in r2x-plexos are stored with a fixed 1-hour
    resolution by the CSV parser regardless of the original data frequency,
    imported series use their number of data points as a proxy for the original
    sampling period. Newly translated series retain their cadence in resolution.

    **Constant series (all values identical)** are treated as ``Max Energy Day``
    regardless of length.  A constant 8760-row series is a scalar ``Max Energy Day``
    property that was expanded to an hourly profile during export.  Using it as
    ``Max Energy Hour`` would be non-binding (budget >> generator capacity) and
    therefore meaningless in PLEXOS.

    For non-constant series the row-count heuristic applies:

    ============  =============  ==================
    Row count     Frequency      PLEXOS property
    ============  =============  ==================
    > 366         hourly         Max Energy Hour
    > 52 - 366    daily          Max Energy Day
    > 12 - 52     weekly         Max Energy Week
    > 1 - 12      monthly        Max Energy Month
    1             annual         Max Energy Year
    ============  =============  ==================

    Parameters
    ----------
    ts : SingleTimeSeries
        The resolved hydro_budget time series.

    Returns
    -------
    str
        One of "Max Energy Hour", "Max Energy Day", "Max Energy Week",
        "Max Energy Month", or "Max Energy Year".
    """
    resolution = ts if isinstance(ts, timedelta) else getattr(ts, "resolution", None)
    if isinstance(resolution, timedelta) and (isinstance(ts, timedelta) or resolution > timedelta(hours=1)):
        total_hours = resolution.total_seconds() / 3600
        if total_hours <= 1:
            return "Max Energy Hour"
        elif total_hours <= 24:
            return "Max Energy Day"
        elif total_hours <= 168:
            return "Max Energy Week"
        elif total_hours <= 744:
            return "Max Energy Month"
        else:
            return "Max Energy Year"

    data = ts.data
    # Constant series: scalar budget expanded to an hourly profile → treat as daily cap
    if len(set(data)) == 1:
        return "Max Energy Day"

    n = len(data)
    if n > 366:
        return "Max Energy Hour"
    elif n > 52:
        return "Max Energy Day"
    elif n > 12:
        return "Max Energy Week"
    elif n > 1:
        return "Max Energy Month"
    else:
        return "Max Energy Year"
