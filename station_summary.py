"""Daily station coverage derived from the meteorological source data."""

from dataclasses import dataclass
from datetime import date

import polars as pl


STATION_METADATA = {
    "station_id", "station_name", "region_id", "region_name",
    "lat", "lon", "station_elevation", "date",
}
# The source also contains this missing-value marker in soil temperatures.
MISSING_VALUE_MARKERS = (-9999,)


@dataclass(frozen=True)
class ParameterCoverage:
    valid_days: int
    expected_days: int

    @property
    def missing_days(self) -> int:
        return self.expected_days - self.valid_days

    @property
    def coverage_percent(self) -> float:
        return 100 * self.valid_days / self.expected_days if self.expected_days else 0.0

    @property
    def missing_percent(self) -> float:
        return 100 - self.coverage_percent if self.expected_days else 0.0


@dataclass(frozen=True)
class StationSummary:
    region: str
    station: str
    start_date: date | None
    end_date: date | None
    expected_days: int
    observed_days: int
    parameters: dict[str, ParameterCoverage]

    @property
    def years(self) -> float:
        return self.expected_days / 365.2425


def build_station_summaries(source: pl.LazyFrame) -> dict[tuple[str, str], StationSummary]:
    """Count distinct valid dates, including absent calendar days in the denominator.

    A duplicate day contributes at most once per parameter. A day is covered
    when at least one of its records has a finite value other than a missing
    marker. Station identifiers and coordinates are not measured parameters.
    """
    schema = source.collect_schema()
    parameters = [
        name for name, dtype in schema.items()
        if name not in STATION_METADATA and dtype.is_numeric()
    ]
    counts = []
    for name in parameters:
        value = pl.col(name)
        valid = (
            pl.col("date").is_not_null()
            & value.is_not_null()
            & value.is_finite()
            & ~value.is_in(MISSING_VALUE_MARKERS)
        )
        counts.append(pl.col("date").filter(valid).n_unique().alias(name))

    aggregated = (
        source.with_columns(pl.col("date").cast(pl.Date))
        .group_by("region_name", "station_name")
        .agg(
            pl.col("date").min().alias("start_date"),
            pl.col("date").max().alias("end_date"),
            pl.col("date").drop_nulls().n_unique().alias("observed_days"),
            *counts,
        )
        .collect(engine="streaming")
    )
    summaries = {}
    for row in aggregated.iter_rows(named=True):
        start, end = row["start_date"], row["end_date"]
        expected = (end - start).days + 1 if start is not None and end is not None else 0
        region, station = str(row["region_name"]), str(row["station_name"])
        summaries[(region, station)] = StationSummary(
            region=region,
            station=station,
            start_date=start,
            end_date=end,
            expected_days=expected,
            observed_days=row["observed_days"],
            parameters={
                name: ParameterCoverage(valid_days=row[name], expected_days=expected)
                for name in parameters
            },
        )
    return summaries


def format_station_summary(summary: StationSummary) -> str:
    lines = [f"📍 وضعیت ایستگاه: {summary.station}", f"استان: {summary.region}"]
    if not summary.expected_days:
        return "\n".join(lines + ["\nداده دارای تاریخ معتبر برای این ایستگاه موجود نیست."])
    lines.extend([
        f"📅 شروع داده‌ها (میلادی): {summary.start_date.isoformat()}",
        f"📅 پایان داده‌ها (میلادی): {summary.end_date.isoformat()}",
        f"⏳ طول بازه: حدود {summary.years:.1f} سال ({summary.expected_days:,} روز)",
        f"روزهای دارای رکورد: {summary.observed_days:,}",
        "",
        "📊 درصد پوشش و داده گمشده هر متغیر:",
    ])
    for name, coverage in summary.parameters.items():
        lines.append(
            f"• {name}: پوشش {coverage.coverage_percent:.1f}٪"
            f" | گمشده {coverage.missing_percent:.1f}٪"
        )
    lines.extend([
        "",
        "مبنای درصدها: همه روزهای این بازه، شامل روزهای بدون رکورد. "
        "تاریخ تکراری فقط یک بار محاسبه می‌شود.",
        "مقادیر خالی، NaN، نامتناهی و -9999 گمشده محسوب می‌شوند.",
        "نام متغیرها مطابق ستون‌های فایل دانلود است.",
    ])
    return "\n".join(lines)
