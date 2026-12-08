SET NOCOUNT ON;
DECLARE @first_date_key int = ?, @last_date_key int = ?;

WITH pickups AS (
    SELECT taxi.DateKey, taxi.ZoneKey, taxi.TripCount, taxi.FareAmountUsd, taxi.TotalAmountUsd, taxi.TotalAmountEur
    FROM dbo.FactTaxiDaily AS taxi
    JOIN dbo.DimTripEnd AS trip_end ON trip_end.TripEndKey = taxi.TripEndKey
    WHERE trip_end.TripEnd = 'Pickup' AND taxi.DateKey BETWEEN @first_date_key AND @last_date_key
),
taxi_days AS (
    SELECT
        DateKey,
        SUM(TripCount) AS trips,
        SUM(TotalAmountUsd) AS revenue_usd,
        SUM(TotalAmountEur) AS revenue_eur,
        SUM(FareAmountUsd) / NULLIF(SUM(TripCount), 0) AS avg_fare_usd
    FROM pickups
    GROUP BY DateKey
),
zone_ranks AS (
    SELECT
        DateKey,
        ZoneKey,
        ROW_NUMBER() OVER (PARTITION BY DateKey ORDER BY SUM(TripCount) DESC, ZoneKey) AS zone_rank
    FROM pickups
    WHERE ZoneKey <> -1
    GROUP BY DateKey, ZoneKey
),
pollution AS (
    SELECT
        air.DateKey,
        SUM(CASE WHEN pollutant.Pollutant = 'pm25' THEN air.AvgValue * air.SensorCount END)
            / NULLIF(SUM(CASE WHEN pollutant.Pollutant = 'pm25' THEN air.SensorCount END), 0) AS avg_pm25,
        SUM(CASE WHEN pollutant.Pollutant = 'no2' THEN air.AvgValue * air.SensorCount END)
            / NULLIF(SUM(CASE WHEN pollutant.Pollutant = 'no2' THEN air.SensorCount END), 0) AS avg_no2
    FROM dbo.FactAirQualityDaily AS air
    JOIN dbo.DimPollutant AS pollutant ON pollutant.PollutantKey = air.PollutantKey
    WHERE pollutant.Pollutant IN ('pm25', 'no2') AND air.DateKey BETWEEN @first_date_key AND @last_date_key
    GROUP BY air.DateKey
),
weather AS (
    SELECT
        DateKey,
        AVG(TemperatureCelsius) AS avg_temperature_celsius,
        SUM(PrecipitationMillimetres) AS precipitation_millimetres
    FROM dbo.FactWeatherHourly
    WHERE DateKey BETWEEN @first_date_key AND @last_date_key
    GROUP BY DateKey
)
SELECT
    calendar.Date AS date,
    taxi_days.trips,
    CAST(taxi_days.revenue_usd AS decimal(14, 2)) AS revenue_usd,
    CAST(taxi_days.revenue_eur AS decimal(14, 2)) AS revenue_eur,
    CAST(fx.ExchangeRate AS decimal(10, 4)) AS usd_per_eur,
    CAST(taxi_days.avg_fare_usd AS decimal(10, 2)) AS avg_fare_usd,
    CAST(pollution.avg_pm25 AS decimal(10, 2)) AS avg_pm25,
    CAST(pollution.avg_no2 AS decimal(10, 4)) AS avg_no2,
    CAST(weather.avg_temperature_celsius AS decimal(5, 1)) AS avg_temperature_celsius,
    CAST(weather.precipitation_millimetres AS decimal(6, 1)) AS precipitation_millimetres,
    zone.Zone AS busiest_zone
FROM taxi_days
JOIN dbo.DimDate AS calendar ON calendar.DateKey = taxi_days.DateKey
LEFT JOIN dbo.DimFX AS fx
    ON fx.DateKey = taxi_days.DateKey AND fx.BaseCurrency = 'EUR' AND fx.QuoteCurrency = 'USD'
LEFT JOIN pollution ON pollution.DateKey = taxi_days.DateKey
LEFT JOIN weather ON weather.DateKey = taxi_days.DateKey
LEFT JOIN zone_ranks ON zone_ranks.DateKey = taxi_days.DateKey AND zone_ranks.zone_rank = 1
LEFT JOIN dbo.DimZone AS zone ON zone.ZoneKey = zone_ranks.ZoneKey
ORDER BY taxi_days.DateKey;
