from collections.abc import Iterable
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from statistics import median
from zoneinfo import ZoneInfo

NYC_TIME_ZONE = ZoneInfo("America/New_York")
TABLE = "nyc_weather_hourly"
TEMPERATURE_BANDS = ((0, "freezing"), (10, "cold"), (20, "mild"), (27, "warm"))
HOTTEST_BAND = "hot"
WIND_BANDS = ((2, "calm"), (20, "light"), (39, "moderate"), (62, "strong"))
STRONGEST_WIND_BAND = "gale"
HEAT_INDEX_MIN_CELSIUS = 27
WIND_CHILL_MAX_CELSIUS = 10
WIND_CHILL_MIN_WIND_KMH = 4.8
NORM_WEEKS = 8
MIN_NORM_WEEKS = 4
DAYS_PER_WEEK = 7
NORM_LOOKBACK = timedelta(days=NORM_WEEKS * DAYS_PER_WEEK)
TAG_NAMES = ("condition_group", "temperature_band", "wind_band", "is_precipitating", "day_part")
MEASURED_FIELDS = (
    "weather_code",
    "temperature_celsius",
    "apparent_temperature_celsius",
    "relative_humidity_percent",
    "precipitation_millimetres",
    "snowfall_centimetres",
    "cloud_cover_percent",
    "wind_speed_kmh",
    "wind_gusts_kmh",
    "surface_pressure_hpa",
    "trips",
    "pm25",
    "no2",
    "o3",
)
DERIVED_FIELDS = ("hour_of_day", "heat_index_celsius", "wind_chill_celsius", "trips_vs_hour_norm")
FIELD_NAMES = (*MEASURED_FIELDS, *DERIVED_FIELDS)


@dataclass(frozen=True)
class WeatherHour:
    date_key: int
    hour_key: int
    day_part: str
    weather_code: int
    condition_group: str
    is_precipitation: bool
    temperature_celsius: float
    apparent_temperature_celsius: float | None
    relative_humidity_percent: float | None
    precipitation_millimetres: float | None
    snowfall_centimetres: float | None
    cloud_cover_percent: float | None
    wind_speed_kmh: float | None
    wind_gusts_kmh: float | None
    surface_pressure_hpa: float | None
    trips: int | None
    pm25: float | None
    no2: float | None
    o3: float | None

    @property
    def day(self) -> date:
        return datetime.strptime(str(self.date_key), "%Y%m%d").date()


@dataclass(frozen=True)
class WeatherPoint:
    time: datetime
    tags: dict
    fields: dict


def hour_start_utc(day: date, hour: int) -> datetime:
    wall_clock = datetime(day.year, day.month, day.day, hour, tzinfo=NYC_TIME_ZONE, fold=0)
    return wall_clock.astimezone(UTC)


def date_key(moment: datetime) -> int:
    return int(moment.astimezone(NYC_TIME_ZONE).strftime("%Y%m%d"))


def _band(value: float, bands: tuple, top_band: str) -> str:
    return next((name for upper_bound, name in bands if value < upper_bound), top_band)


def temperature_band(temperature_celsius: float) -> str:
    return _band(temperature_celsius, TEMPERATURE_BANDS, HOTTEST_BAND)


def wind_band(wind_speed_kmh: float | None) -> str | None:
    return None if wind_speed_kmh is None else _band(wind_speed_kmh, WIND_BANDS, STRONGEST_WIND_BAND)


def _fahrenheit(celsius: float) -> float:
    return celsius * 9 / 5 + 32


def _celsius(fahrenheit: float) -> float:
    return (fahrenheit - 32) * 5 / 9


def heat_index_celsius(temperature_celsius: float, relative_humidity_percent: float | None) -> float | None:
    if relative_humidity_percent is None or temperature_celsius <= HEAT_INDEX_MIN_CELSIUS:
        return None
    t, rh = _fahrenheit(temperature_celsius), relative_humidity_percent
    heat_index = (
        -42.379
        + 2.04901523 * t
        + 10.14333127 * rh
        - 0.22475541 * t * rh
        - 0.00683783 * t * t
        - 0.05481717 * rh * rh
        + 0.00122874 * t * t * rh
        + 0.00085282 * t * rh * rh
        - 0.00000199 * t * t * rh * rh
    )
    return round(_celsius(heat_index), 1)


def wind_chill_celsius(temperature_celsius: float, wind_speed_kmh: float | None) -> float | None:
    if wind_speed_kmh is None or temperature_celsius >= WIND_CHILL_MAX_CELSIUS or wind_speed_kmh <= WIND_CHILL_MIN_WIND_KMH:
        return None
    wind_factor = wind_speed_kmh**0.16
    return round(13.12 + 0.6215 * temperature_celsius - 11.37 * wind_factor + 0.3965 * temperature_celsius * wind_factor, 1)


def trips_vs_hour_norm(hours: Iterable[WeatherHour]) -> dict:
    trips_by_slot = {(hour.day, hour.hour_key): hour.trips for hour in hours if hour.trips is not None}
    norms = {}
    for (day, hour_key), trips in trips_by_slot.items():
        earlier_weeks = (day - timedelta(days=DAYS_PER_WEEK * week) for week in range(1, NORM_WEEKS + 1))
        history = [trips_by_slot[slot] for slot in ((earlier, hour_key) for earlier in earlier_weeks) if slot in trips_by_slot]
        typical = median(history) if len(history) >= MIN_NORM_WEEKS else 0
        if typical:
            norms[(day, hour_key)] = round(trips / typical, 3)
    return norms


def _without_missing(values: dict) -> dict:
    return {name: value for name, value in values.items() if value is not None}


def to_point(hour: WeatherHour, norm: float | None) -> WeatherPoint:
    tags = {
        "condition_group": hour.condition_group,
        "temperature_band": temperature_band(hour.temperature_celsius),
        "wind_band": wind_band(hour.wind_speed_kmh),
        "is_precipitating": str(hour.is_precipitation).lower(),
        "day_part": hour.day_part,
    }
    measured = {name: getattr(hour, name) for name in MEASURED_FIELDS}
    derived = {
        "hour_of_day": hour.hour_key,
        "heat_index_celsius": heat_index_celsius(hour.temperature_celsius, hour.relative_humidity_percent),
        "wind_chill_celsius": wind_chill_celsius(hour.temperature_celsius, hour.wind_speed_kmh),
        "trips_vs_hour_norm": norm,
    }
    return WeatherPoint(hour_start_utc(hour.day, hour.hour_key), _without_missing(tags), _without_missing({**measured, **derived}))


def to_points(hours: list[WeatherHour], first: datetime, end: datetime) -> list[WeatherPoint]:
    norms = trips_vs_hour_norm(hours)
    points = (to_point(hour, norms.get((hour.day, hour.hour_key))) for hour in hours)
    return [point for point in points if first <= point.time < end]
