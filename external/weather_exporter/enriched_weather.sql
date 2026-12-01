SET NOCOUNT ON;
DECLARE @first_date_key int = ?, @last_date_key int = ?;

WITH pickups AS (
    SELECT taxi.DateKey, taxi.HourKey, SUM(taxi.TripCount) AS trips
    FROM dbo.FactTaxiHourly AS taxi
    JOIN dbo.DimTripEnd AS trip_end ON trip_end.TripEndKey = taxi.TripEndKey
    WHERE trip_end.TripEnd = 'Pickup' AND taxi.DateKey BETWEEN @first_date_key AND @last_date_key
    GROUP BY taxi.DateKey, taxi.HourKey
),
pollution AS (
    SELECT
        air.DateKey,
        air.HourKey,
        SUM(CASE WHEN pollutant.Pollutant = 'pm25' THEN air.AvgValue * air.SensorCount END)
            / NULLIF(SUM(CASE WHEN pollutant.Pollutant = 'pm25' THEN air.SensorCount END), 0) AS pm25,
        SUM(CASE WHEN pollutant.Pollutant = 'no2' THEN air.AvgValue * air.SensorCount END)
            / NULLIF(SUM(CASE WHEN pollutant.Pollutant = 'no2' THEN air.SensorCount END), 0) AS no2,
        SUM(CASE WHEN pollutant.Pollutant = 'o3' THEN air.AvgValue * air.SensorCount END)
            / NULLIF(SUM(CASE WHEN pollutant.Pollutant = 'o3' THEN air.SensorCount END), 0) AS o3
    FROM dbo.FactAirQualityHourly AS air
    JOIN dbo.DimPollutant AS pollutant ON pollutant.PollutantKey = air.PollutantKey
    WHERE pollutant.Pollutant IN ('pm25', 'no2', 'o3') AND air.DateKey BETWEEN @first_date_key AND @last_date_key
    GROUP BY air.DateKey, air.HourKey
)
SELECT
    weather.DateKey AS date_key,
    weather.HourKey AS hour_key,
    day_hour.DayPart AS day_part,
    weather.WeatherCode AS weather_code,
    weather_condition.ConditionGroup AS condition_group,
    weather_condition.IsPrecipitation AS is_precipitation,
    weather.TemperatureCelsius AS temperature_celsius,
    weather.ApparentTemperatureCelsius AS apparent_temperature_celsius,
    weather.RelativeHumidityPercent AS relative_humidity_percent,
    weather.PrecipitationMillimetres AS precipitation_millimetres,
    weather.SnowfallCentimetres AS snowfall_centimetres,
    weather.CloudCoverPercent AS cloud_cover_percent,
    weather.WindSpeedKmh AS wind_speed_kmh,
    weather.WindGustsKmh AS wind_gusts_kmh,
    weather.SurfacePressureHpa AS surface_pressure_hpa,
    pickups.trips,
    pollution.pm25,
    pollution.no2,
    pollution.o3
FROM dbo.FactWeatherHourly AS weather
JOIN dbo.DimWeatherCondition AS weather_condition ON weather_condition.WeatherCode = weather.WeatherCode
JOIN dbo.DimHour AS day_hour ON day_hour.HourKey = weather.HourKey
LEFT JOIN pickups ON pickups.DateKey = weather.DateKey AND pickups.HourKey = weather.HourKey
LEFT JOIN pollution ON pollution.DateKey = weather.DateKey AND pollution.HourKey = weather.HourKey
WHERE weather.DateKey BETWEEN @first_date_key AND @last_date_key
ORDER BY weather.DateKey, weather.HourKey;
