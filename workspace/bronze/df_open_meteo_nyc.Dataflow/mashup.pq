section Section1;

[DataDestinations = {[Definition = [Kind = "Reference", QueryName = "bronze_open_meteo_hourly_DataDestination", IsNewTarget = true], Settings = [Kind = "Manual", AllowCreation = true, ColumnSettings = [Mappings = {[SourceColumnName = "latitude", DestinationColumnName = "latitude"], [SourceColumnName = "longitude", DestinationColumnName = "longitude"], [SourceColumnName = "time", DestinationColumnName = "time"], [SourceColumnName = "temperature_2m", DestinationColumnName = "temperature_2m"], [SourceColumnName = "apparent_temperature", DestinationColumnName = "apparent_temperature"], [SourceColumnName = "relative_humidity_2m", DestinationColumnName = "relative_humidity_2m"], [SourceColumnName = "dew_point_2m", DestinationColumnName = "dew_point_2m"], [SourceColumnName = "precipitation", DestinationColumnName = "precipitation"], [SourceColumnName = "rain", DestinationColumnName = "rain"], [SourceColumnName = "snowfall", DestinationColumnName = "snowfall"], [SourceColumnName = "cloud_cover", DestinationColumnName = "cloud_cover"], [SourceColumnName = "wind_speed_10m", DestinationColumnName = "wind_speed_10m"], [SourceColumnName = "wind_direction_10m", DestinationColumnName = "wind_direction_10m"], [SourceColumnName = "wind_gusts_10m", DestinationColumnName = "wind_gusts_10m"], [SourceColumnName = "surface_pressure", DestinationColumnName = "surface_pressure"], [SourceColumnName = "weather_code", DestinationColumnName = "weather_code"], [SourceColumnName = "ingested_at", DestinationColumnName = "ingested_at"]}], DynamicSchema = false, UpdateMethod = [Kind = "Append"], TypeSettings = [Kind = "Table"]]]}]
shared bronze_open_meteo_hourly = let
    CityHallLatitude = 40.7143,
    CityHallLongitude = -74.006,
    ScopeStart = #date(2016, 3, 1),
    LastDay = Date.AddDays(Date.From(DateTimeZone.UtcNow()), -2),
    Variables = {
        "temperature_2m", "apparent_temperature", "relative_humidity_2m", "dew_point_2m", "precipitation", "rain",
        "snowfall", "cloud_cover", "wind_speed_10m", "wind_direction_10m", "wind_gusts_10m", "surface_pressure", "weather_code"
    },
    Key = {"latitude", "longitude", "time"},
    Existing = Lakehouse.Contents([CreateNavigationProperties = false, EnableFolding = true]){[workspaceId = "."]}[Data]{[lakehouseName = "lh_bronze"]}[Data]{[Id = "bronze_open_meteo_hourly", ItemKind = "Table"]}?[Data]?,
    LatestTime = if Existing = null then null else List.Max(Existing[time]),
    FirstDay = if LatestTime = null then ScopeStart else Date.From(LatestTime),
    WindowStarts = List.Generate(() => FirstDay, each _ <= LastDay, each Date.AddYears(_, 1)),
    GetWindow = (windowStart as date) as table =>
        let
            WindowEnd = List.Min({Date.AddDays(Date.AddYears(windowStart, 1), -1), LastDay}),
            Response = Json.Document(
                Web.Contents(
                    "https://archive-api.open-meteo.com",
                    [
                        RelativePath = "v1/archive",
                        Headers = [#"Accept-Encoding" = "identity", Accept = "application/json"],
                        Query = [
                            latitude = Text.From(CityHallLatitude, "en-US"),
                            longitude = Text.From(CityHallLongitude, "en-US"),
                            start_date = Date.ToText(windowStart, [Format = "yyyy-MM-dd"]),
                            end_date = Date.ToText(WindowEnd, [Format = "yyyy-MM-dd"]),
                            hourly = Text.Combine(Variables, ","),
                            timezone = "GMT"
                        ]
                    ]
                )
            ),
            Fields = {"time"} & Variables,
            Hourly = Table.FromColumns(List.Transform(Fields, each Record.Field(Response[hourly], _)), Fields),
            WithLatitude = Table.AddColumn(Hourly, "latitude", each Response[latitude]),
            WithLongitude = Table.AddColumn(WithLatitude, "longitude", each Response[longitude])
        in
            WithLongitude,
    Windows = Table.Combine(List.Transform(WindowStarts, GetWindow)),
    Ordered = Table.SelectColumns(Windows, Key & Variables),
    Typed = Table.TransformColumnTypes(
        Ordered,
        {
            {"latitude", type nullable number},
            {"longitude", type nullable number},
            {"time", type nullable datetime},
            {"temperature_2m", type nullable number},
            {"apparent_temperature", type nullable number},
            {"relative_humidity_2m", type nullable number},
            {"dew_point_2m", type nullable number},
            {"precipitation", type nullable number},
            {"rain", type nullable number},
            {"snowfall", type nullable number},
            {"cloud_cover", type nullable number},
            {"wind_speed_10m", type nullable number},
            {"wind_direction_10m", type nullable number},
            {"wind_gusts_10m", type nullable number},
            {"surface_pressure", type nullable number},
            {"weather_code", Int64.Type}
        },
        "en-US"
    ),
    Published = Table.SelectRows(Typed, each [temperature_2m] <> null),
    NewRows = if Existing = null then Published else Table.RemoveColumns(Table.NestedJoin(Published, Key, Table.SelectColumns(Existing, Key), Key, "existing", JoinKind.LeftAnti), {"existing"}),
    WithIngestedAt = Table.AddColumn(NewRows, "ingested_at", each DateTimeZone.RemoveZone(DateTimeZone.UtcNow()), type datetime)
in
    WithIngestedAt;

shared bronze_open_meteo_hourly_DataDestination = let
    Pattern = Lakehouse.Contents([CreateNavigationProperties = false, EnableFolding = false]),
    Navigation_1 = Pattern{[workspaceId = "."]}[Data],
    Navigation_2 = Navigation_1{[lakehouseName = "lh_bronze"]}[Data],
    TableNavigation = Navigation_2{[Id = "bronze_open_meteo_hourly", ItemKind = "Table"]}?[Data]?
in
    TableNavigation;
