# Governance

Policies for the data in this workspace: what it is, who may use it and how, where secrets live, how long data is
kept, how quality is enforced, how changes ship and when data refreshes. Tables and columns:
[data_dictionary.md](data_dictionary.md); item and table flow: [lineage.md](lineage.md).

## Data classification

| Class | Applies to | Handling |
|---|---|---|
| Public open data | every table and file in `lh_bronze`, `lh_silver`, `wh_gold`, `sm_gold`, `rpt_nyc_insights`, the Neon Postgres database `nyc_analytics` and the Grafana dashboard | no access restriction needed beyond the workspace; keep the source attribution (see *Licences*) on anything published |
| Secret | the OpenAQ API key; the service principal secret, Postgres passwords and Grafana token of `external/` | Key Vault or `external/.env` only, see *Secrets* |

* **No PII is processed for analysis.** Taxi trip records carry times, taxi zones, distances and amounts, no passenger
  or driver identity. Exchange rates, GDP and air quality readings describe currencies, countries and sensors.
* One bronze column is close to personal data: `bronze_openaq_locations.owner_name` (owners of low-cost sensors, some
  are personal nicknames). `nb_silver_air_quality` drops it, so it never reaches silver, gold or the report. Don't add
  it back.
* Sensor coordinates (`latitude`, `longitude`) describe a monitoring site, not a person, and are already public on
  OpenAQ.

## Licences

Checked on the providers' sites on 2026-11-25. Recheck before publishing outside the organisation: terms change.

| Source | Data | Terms | Our handling |
|---|---|---|---|
| NYC Taxi & Limousine Commission | yellow and High Volume FHV trip records, `taxi_zone_lookup.csv`, `taxi_zones.zip` | The TLC trip data page names no open licence; the NYC.gov terms of use apply (content provided "as is", no warranty). TLC states the trip data comes from the technology providers and makes no representation as to its accuracy. NYC publishes agency data open by default under its Open Data Law. | Credit "NYC Taxi & Limousine Commission"; treat accuracy as unwarranted (the silver rules exist for that). Before redistributing the data outside the organisation, confirm the terms on the dataset's NYC Open Data page. |
| OpenAQ | locations, sensors, daily and hourly measurements | No single licence: OpenAQ aggregates openly licensed data, and each provider's own licence applies (the API lists them under `licenses`). Data is offered as is, without warranty; an API key is required, scraping is forbidden, and the hosted API may not be used to build a product that substantially duplicates OpenAQ. | Credit OpenAQ and the original provider (`provider_name`); check the licence of each provider before redistributing. |
| World Bank | `NY.GDP.MKTP.CD` (GDP, current US$) | Creative Commons Attribution 4.0 (CC BY 4.0) unless a dataset is labelled otherwise, plus the World Bank dataset terms: no implied endorsement, no use of the World Bank name or logos; datasets and APIs provided without warranty. | Credit in the form "The World Bank: [dataset name]: [data source]", here World Development Indicators, GDP (current US$). |
| Open-Meteo | Historical Weather API, hourly ERA5 / ERA5-Land reanalysis at NYC City Hall | Data under Creative Commons Attribution 4.0 (CC BY 4.0): credit the source, link the licence, state changes; Open-Meteo asks for "Weather data by Open-Meteo.com" with a link wherever the data is shown. The free API is for non-commercial use only (Open-Meteo terms); ERA5 itself comes from the Copernicus Climate Change Service. | Credit "Weather data by Open-Meteo.com" with a link to CC BY 4.0 on the Grafana dashboard (text panel) and the report's Weather page (visual title). Changes: variables renamed with units, out-of-range hours dropped, hours aggregated to NYC wall-clock hours in gold. Commercial use needs an Open-Meteo API subscription. |
| European Central Bank | `EXR` `D.USD.EUR.SP00.A` reference rates | ESCB policy on the reuse of statistics: free reuse, commercial or not, if the source is credited and the statistics and metadata are not modified; third-party data is excluded. | Credit "Source: ECB statistics". Published rates are kept unchanged; the rates silver fills in for weekends and holidays are derived values and are marked `is_published = false`. |

Pages read: [nyc.gov TLC trip record data](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page),
[NYC.gov terms of use](https://www.nyc.gov/home/terms-of-use.page),
[OpenAQ terms of use](https://docs.openaq.org/about/terms),
[World Bank dataset terms](https://www.worldbank.org/ext/en/legal/terms-conditions/datasets),
[Open-Meteo licence](https://open-meteo.com/en/licence) and [terms](https://open-meteo.com/en/terms) (checked 2026-12-01),
[ECB reuse policy](https://www.ecb.europa.eu/stats/ecb_statistics/governance_and_quality_framework/html/usage_policy.en.html).

## Secrets

* The only secret is the OpenAQ API key: secret `openaq-api-key` in the Key Vault
  `https://fabric-project-secrets.vault.azure.net/`.
* `pl_ingest_openaq` reads it with a Web activity over a Web v2 connection (token audience `https://vault.azure.net`),
  with secure output, keeps it in the `openaq_api_key` variable (secure output) and passes it to `df_openaq_nyc` as a
  public parameter (secure input). The key is never typed into the dataflow and never stored in Git.
* `nb_ingest_openaq` reads it with `notebookutils.credentials.getSecret(openaq_key_vault_url, openaq_secret_name)`.
  Its `openaq_api_key` parameter is for local debugging only; leave it empty in Fabric.
* The identity behind the Key Vault connection needs **Key Vault Secrets User** on the vault and nothing more.
* `external/` jobs read secrets from `external/.env` only (gitignored; `external/.env.example` lists the variables with
  empty values): `AZURE_CLIENT_SECRET` of the service principal, `PG_PASSWORD` (Neon owner login, used by
  `weather_exporter`), `PG_GRAFANA_PASSWORD` (login `grafana_reader` with `SELECT` on `nyc_weather_hourly` only, stored
  by Grafana in the datasource's secure fields) and `GRAFANA_TOKEN` (Grafana service account, Admin, used by
  `grafana/publish.py`). No password or token
  is written to the repo, the dashboard JSON or the image (`.dockerignore` excludes `.env`; compose passes it at run
  time). Move them to Key Vault when the jobs run on Azure.
* Service principal `sp-fabric-analytics-external`: Entra app (single tenant) with client secret `ExternalDB`
  (expires 2027-05-30, rotate before). Member of the security group `HELL`, the only group in the tenant setting
  *Service principals can call Fabric public APIs*. No workspace role; `wh_gold` is shared with it with *Read all data
  using SQL*, so in Fabric it can read the gold tables and nothing else.
* `external/snapshot_exporter` writes Dropbox through its own Dropbox app with *App folder* access and the scopes
  `files.metadata.read` and `files.content.write`: it sees `/Apps/<app name>/` only, never the rest of the Dropbox,
  and uploads with `mode: add`, so it cannot overwrite a file. Its app key, app secret and refresh token live in
  GitHub repository secrets and `external/.env`. The refresh token does not expire; after a leak, disconnect the app
  (**Dropbox → Settings → Connected apps**) and regenerate the app secret, then run `dropbox_authorize` again.
* The flow *NYC export notification* mails through the built-in Mail connector (no account, no secret). Admin
  addresses are a flow variable, not in the repo. See [power_automate.md](power_automate.md).
* `external/quality_bot` runs as an Azure Function with a system-assigned managed identity, no client secret. The
  identity is in `HELL`, has the workspace role **Contributor** (start `nb_data_quality`, read `lh_silver` files) and
  **Key Vault Secrets User** on `fabric-project-secrets`. The export principal stays read-only on `wh_gold`.
* The Telegram bot token is the Key Vault secret `telegram-bot-token`. The function app reads it through a Key Vault
  reference app setting; `nb_data_quality` reads it with `notebookutils.credentials.getSecret` as the identity that
  started the run. `external/.env` holds it only to run `register_webhook`. Telegram errors in the notebook and the
  function never include the request URL, which carries the token. Revoke a leaked token with @BotFather (`/revoke`),
  update the secret and run `register_webhook` again.
* Every text the function sends or edits in Telegram, and every error, report and message the notebook writes, goes
  through `redact`: Fabric ids become `workspaces/(workspace_id)`, `items/(item_id)` and `(id)` anywhere else (OneLake
  paths, job ids). Errors are redacted before they are shortened, so a cut never leaves part of an id. The bot and the
  notebook keep the same patterns (`tests/external/test_quality_bot.py` checks it).
* Telegram bots are public: anyone who finds the bot's name can message it. The function answers 401 to requests
  without the webhook secret (`TELEGRAM_WEBHOOK_SECRET`, compared in constant time), so only Telegram can call it, and
  answers only chats listed in `TELEGRAM_ALLOWED_CHAT_IDS` (required, the function fails without it), so a stranger
  cannot start Fabric jobs or read quality results. Chat ids are not secret but stay out of the repo too.
* The scheduled exports (`.github/workflows/weather_export.yml`, `snapshot_export.yml`) read their credentials from
  GitHub repository secrets.
  It writes Neon as `weather_writer` (`SELECT`, `INSERT`, `UPDATE` on `nyc_weather_hourly`, `CREATE` on schema
  `public`, no `DELETE`); the Neon owner login stays in the Neon console and is never stored in GitHub.
* Connections (HTTP, Web, Lakehouse) are tenant objects bound in Fabric, not secrets in the repo. `parameter.yml`
  holds only connection ids and endpoints per environment.

## Access

* Access is by Fabric workspace role (Admin, Member, Contributor, Viewer). Grant Viewer to report consumers,
  Contributor to people who run or edit pipelines and notebooks, Member or Admin only to workspace owners.
* The identity that deploys with `fabric-cicd` needs Contributor, Member or Admin on the target workspace.
* `sm_gold` reads `wh_gold` in Direct Lake mode through its data source credentials (OAuth2), so report users see the
  whole star schema their role allows.
* **Row-level security is not implemented.** Every report user sees every zone, day and pollutant. All data is public
  (see *Data classification*), so no role-specific views are required today.

## Retention

| Data | Kept | Mechanism |
|---|---|---|
| Bronze raw files (trip parquet, taxi zone shapefile, OpenAQ JSONL) | indefinitely | never deleted by any item; they allow every silver table to be rebuilt |
| Bronze tables | indefinitely, append-only | no item deletes or updates bronze rows; `nb_compact_bronze_tables` rewrites small files (`OPTIMIZE`) without changing rows |
| Old Delta file versions (bronze OpenAQ facts, every silver table) | 168 hours | `VACUUM ... RETAIN 168 HOURS` in `nb_compact_bronze_tables` and after every silver load except `append_missing` (`vacuum_after_load`); 168 hours is the Delta minimum, so time travel reaches back 7 days |
| Silver tables | as long as bronze | rebuilt from bronze by `pl_silver_startup` |
| Gold tables | as long as silver | rebuilt from silver by `nb_gold_star_schema` with `load_mode = rebuild` |

## Quality rules

Every silver notebook names its rules in `invalid_*_rules`: a dict of rule name to a never-null condition. A row hit by
any rule is dropped (`is_invalid` in `nb_silver_delta_tables`); then one row per key is kept. Every run exits
(`notebookutils.notebook.exit`, visible in the pipeline run output) with a report per table or month: `rows_read`,
`rows_dropped_by_rule` (hits per rule; a row can hit several), `duplicates_removed` (valid rows not written) and
`rows_written`.

| Notebook | Rules | Deduplication | Extra report fields |
|---|---|---|---|
| `nb_silver_taxi_trips` | `invalid_trip_rules`: `missing_timestamp`, `no_nyc_zone` (both zones 264/265), `unrealistic_flex_fare_distance` (flex fare over 100 miles), `stationary_trip`, `unrealistic_speed` (flag `N` or FHV, and over 2.5 miles per minute, a trip with distance and no duration included), `unrealistic_distance` (over 1000 miles), `zero_distance_and_amount`, `no_fare_and_no_pay` (FHV with fare and driver pay both 0 or negative; otherwise an FHV amount at or below 0 becomes null and the trip stays), `voided_payment`, `pickup_outside_file_month`, `dropoff_outside_file_year`, `dropoff_before_pickup` | one row per `TRIP_KEY`; the original trip wins over its refund reversal | one report per file (`taxi_id`, `month`) |
| `nb_silver_taxi_zones` | `invalid_zone_rules`: `missing_location_id` | one row per `location_id` | `zones_without_boundary` |
| `nb_silver_ecb_exchange_rates` | `invalid_rate_rules`: `missing_key`, `non_daily_frequency`, `missing_rate`, `non_positive_rate` | latest `ingested_at` per pair and day | `days_carried_forward` |
| `nb_silver_worldbank_indicators` | `invalid_indicator_rules`: `missing_key`, `non_annual_period`, `missing_value`, `unknown_currency` | latest `ingested_at` per indicator, country and year | - |
| `nb_silver_weather` | `invalid_weather_rules`: `missing_key`, `humidity_out_of_range` (outside 0-100 %), `negative_precipitation` (precipitation, rain or snowfall), `negative_wind` (speed or gusts), `unknown_weather_code` (missing or not in `WMO_WEATHER_CODES`), `temperature_out_of_range` (outside -40..50 °C) | latest `ingested_at` per point and hour | - |
| `nb_silver_air_quality` | `invalid_reading_rules` (hourly and daily): `missing_key`, `missing_value`, `negative_value`, `unsupported_parameter_unit` (`SUPPORTED_UNITS`), `unknown_sensor`, `unfinished_period`; `invalid_sensor_rules`: `missing_key`, `missing_location`, `unsupported_parameter_unit`, `outside_taxi_zones` | latest `ingested_at` per sensor and hour, sensor and day, sensor, location | one report per table |

Enforced as well:

* **Schema.** Silver tables are created from typed DDL (`nb_silver_delta_tables`): a too long `CHAR(n)`/`VARCHAR(n)`
  value or an out-of-range integer fails the write instead of being cut. An outdated table schema fails
  `append_missing` with `OutdatedTableError` until `pl_silver_startup` rebuilds it.
* **Bronze.** Dataflows append only keys not loaded yet; the World Bank dataflow waits for published values
  (`value` not null), the Open-Meteo dataflow for hours with a temperature.
* **Known limit: ERA5 revisions.** Open-Meteo serves the latest days from ERA5T, preliminary values that can be revised
  later (the data lags about 5 days). `df_open_meteo_nyc` never rewrites a bronze row, so a revision of an hour
  already loaded is not picked up; `pl_silver_startup` rebuilds from the same bronze rows and does not fix it either.
  To take revisions, delete the latest weeks from `bronze_open_meteo_hourly` and refresh the dataflow, then rebuild
  silver and gold weather.
* **Data quality suites.** `nb_data_quality` checks the tables after the rules above ran, with Great Expectations 1.x in
  Spark, and reports instead of dropping rows. Started from Telegram (`/quality`, `external/quality_bot`); the notebook sends the result back to the chat.

  | Suite | Batch | Expectations |
  |---|---|---|
  | `taxi` | `silver_taxi_trips`, `taxi_months` (default: latest month every taxi type has) | keys and timestamps not null; `fare_amount` and `total_amount` never null for yellow, under 1 % null for FHV; `taxi_id` in Y, H; location ids 1-265; `trip_duration_minutes` 1-240 for 99 %; `fare_amount` 5/50/95 % quantiles and mean in range; FHV `passenger_count` null; per month: rows in `TAXI_MONTH_TRIPS`, KL divergence of `pickup_hour` against `TAXI_REFERENCE_MONTH` below 0.1 |
  | `air_quality` | `silver_air_quality_hourly` for the last 30 days, `silver_air_quality_daily` in full (2016 on) | per pollutant: no missing hour or day between its first and last one (at least one sensor of that pollutant reported), each run listed under missing periods; keys not null; pollutant in `SUPPORTED_UNITS`; value 0-1000 per pollutant; newest `measured_at_utc` within 6 hours of the run; unique (`sensor_id`, `measured_at_utc`) and (`sensor_id`, `measured_date`) |
  | `weather` | `silver_weather_hourly`, last 30 days | one row per hour between the first and last hour; unique `observed_at_utc`; humidity 0-100; WMO `weather_code`; mean temperature per month in its NYC seasonal range; under 1 % nulls per variable |
  | `fx` | `silver_ecb_exchange_rates` | unique (pair, `rate_date`); rate 0.8-1.6; one row per day between the first and last day of each pair |
  | `worldbank` | `silver_worldbank_indicators` | value above 0; `year` 2016 to the current year; unique (indicator, country, year) |
  | `gold` | `wh_gold`: taxi facts for `taxi_months`, hourly air quality and weather for the last 30 days | `ZoneKey = -1` under 2 % of `FactTaxiHourly` rows; unique hourly keys; every `DateKey` in `DimDate`; pickups per day (`FactTaxiDaily`) 400k-1.2M |

  Every batch also expects at least one row. The ranges are first guesses; tune them on the first full run, then
  freeze them. Each run writes `lh_silver/Files/data_quality/<run_id>/summary.json` and `report.html`; nothing deletes
  them, so remove old runs by hand when the folder grows.
* **Gold.** Air quality sensor days below `min_percent_complete` (75%, as EPA) are left out of `FactAirQualityDaily`;
  `FactAirQualityHourly` takes settled hours only (`air_quality_settle_hours`). Unknown zones map to `ZoneKey = -1`
  instead of being dropped.

## Change management

* **Git is the source of truth.** Every item lives in `workspace/` in the Fabric Git format. Work happens on `dev`;
  `master` is the main branch. A change made in the Fabric UI is committed from the workspace (**Source control →
  Commit**) or ported to the repo; the report is only edited through `scripts/build_report.py`.
* **Deploy** with Fabric Git integration (**Update all**) or `fabric-cicd` (`scripts/deploy.py`, environment values in
  `workspace/parameter.yml`). Items reference each other by `logicalId`, never by a workspace GUID, so the same commit
  deploys to any workspace.
* **Tests are the gate.** Run `.venv/Scripts/python -m pytest tests -q` before every commit and deploy; there is no CI
  server. The suite runs the notebook code on local Spark (rules, cleaning, load modes, gold builders), checks pipeline
  parameters against notebook parameters, item references by `logicalId`, dataflow append keys and connections, item
  description length, that `sm_gold` columns and types match what `nb_gold_star_schema` writes, and that the committed
  report equals the generator's output.
* **Schema changes.** A silver schema change needs `pl_silver_startup` (rebuild). A gold column change needs the
  Warehouse table dropped once before the next run (`overwrite` keeps the old definition), and the TMDL updated.

## Refresh

Schedules are configured in the Fabric UI, not in the repo. The intended cadence, from each item's `.platform`
description and the README *Run order*:

| Item | Cadence | After |
|---|---|---|
| `pl_ingest_taxi` | monthly, late in the month | TLC publication (about two months late) |
| `pl_ingest_fhvhv` | monthly, late in the month | TLC publication (about two months late) |
| `df_ecb_exchange_rates` | daily | ECB publication (TARGET business days) |
| `df_worldbank_indicators` | yearly (or monthly) | World Bank publication |
| `df_open_meteo_nyc` | daily | Open-Meteo ERA5 (about 5 days late) |
| `pl_ingest_openaq` | hourly (`lookback_hours = 3`) and daily (`lookback_hours = 48`, `compact_tables = true`) | - |
| `pl_silver_air_quality` | hourly | `pl_ingest_openaq`; adds days in NYC hour `daily_load_hour` |
| `pl_silver_taxi_trips` | monthly | `pl_ingest_taxi`, `pl_ingest_fhvhv` |
| `pl_silver_ecb_exchange_rates` | daily | `df_ecb_exchange_rates` |
| `pl_silver_worldbank_indicators` | yearly (or monthly) | `df_worldbank_indicators` |
| `pl_silver_weather` | daily | `df_open_meteo_nyc` |
| `pl_gold_hourly` | hourly | `pl_silver_air_quality` |
| `pl_gold_daily` | daily | `pl_silver_ecb_exchange_rates`, `pl_silver_weather` and the daily `pl_silver_air_quality` run |
| `pl_gold_monthly` | monthly | `pl_silver_taxi_trips`, `pl_silver_worldbank_indicators` |
| `pl_silver_startup`, `nb_gold_star_schema` (`rebuild`) | on demand | after rule or schema changes |
| `external/weather_exporter` (GitHub Actions, `weather_export.yml`) | daily 09:30 UTC | `pl_gold_daily`; re-sends the last 72 hours and every hour after the latest one with taxi trips |
| `external/snapshot_exporter` (GitHub Actions, `snapshot_export.yml`) | Mondays 10:00 UTC | `pl_gold_monthly`; uploads the latest 7 taxi days only when their file is not in Dropbox yet, which starts the Power Automate flow |
| `nb_data_quality` | on demand from Telegram (`/quality`) | gold loads; no schedule |

`sm_gold` is Direct Lake: it reads new `wh_gold` rows without a refresh unless automatic updates are turned off.
