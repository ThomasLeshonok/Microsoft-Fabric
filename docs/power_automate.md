# Dropbox export and Power Automate notification

`external/snapshot_exporter` writes one JSON file per period to Dropbox, folder `/Apps/<app name>/nyc-exports`. The
cloud flow **NYC export notification** picks up every new file, emails the first 5 rows and pushes a phone
notification. Everything runs in the cloud: GitHub Actions runs the exporter, the Dropbox API stores the file,
Power Automate sends the mail. No PC has to be on.

```mermaid
flowchart LR
    gha[GitHub Actions<br/>snapshot_export.yml, Mondays 10:00 UTC] --> exporter[snapshot_exporter]
    wh[(wh_gold)] --> exporter
    exporter -- Dropbox API, refresh token --> dropbox[/Dropbox<br/>Apps/app name/nyc-exports/*.json/]
    dropbox -- When a file is created --> flow[Power Automate<br/>NYC export notification]
    flow --> mail[Mail connector<br/>Send an email notification V3]
    flow --> phone[Power Automate mobile app]
```

## 1. Export file

`nyc_daily_insights_<start>_<end>.json`, schema in [data_dictionary.md](data_dictionary.md#dropbox-export-nyc-exportsnyc_daily_insights_start_endjson).
`power_automate/sample_export.json` is a sample, `power_automate/parse_json_schema.json` the *Parse JSON* schema
(nullable numbers, so a day without sensor or weather rows does not fail the flow); a test keeps both in line with the
exporter columns.

The exporter skips a period whose file already exists and uploads with `mode: add`, so it never overwrites. The weekly
run therefore only uploads, and the flow only mails, when a new month of taxi data has reached `wh_gold`. To send a
period again, delete its file in Dropbox and run the workflow.

## 2. Dropbox app (once)

1. [Dropbox App Console](https://www.dropbox.com/developers/apps) → **Create app** → *Scoped access* → *App folder*,
   any free name (for example `nyc-fabric-exports`). *App folder* limits the app to `/Apps/<app name>/`; it cannot
   see the rest of your Dropbox.
2. **Permissions** tab: tick `files.metadata.read` and `files.content.write`, **Submit**. Do this before step 4: a
   refresh token keeps the scopes it was issued with.
3. **Settings** tab: copy *App key* and *App secret* into `external/.env` as `DROPBOX_APP_KEY` and
   `DROPBOX_APP_SECRET`.
4. Get a refresh token (opens no server; you copy a code by hand):
   ```bash
   cd external
   python -m snapshot_exporter.dropbox_authorize
   ```
   Open the printed URL, **Allow**, paste the code. The script prints `DROPBOX_REFRESH_TOKEN=...`; put it in
   `external/.env`. A Dropbox refresh token does not expire; it stops working only when the app is disconnected
   (**Dropbox → Settings → Connected apps**) or the app secret changes.
5. **GitHub repository secrets** `DROPBOX_APP_KEY`, `DROPBOX_APP_SECRET`, `DROPBOX_REFRESH_TOKEN`. The Fabric secrets
   are the ones the weather export already uses.
6. Run **Actions → Snapshot export → Run workflow** once (empty inputs: the latest 7 days with taxi data). The log ends
   with a JSON line: `file_name`, `is_uploaded`, `row_count`, `path`. The first upload creates `/nyc-exports` inside
   the app folder.

## 3. The flow

**My flows → New → Automated cloud flow**, name `NYC export notification`. `fx` = type it in the expression editor.
Titles in `code` are the step titles to set (rename the step).

**1. Dropbox — When a file is created**
- Folder: `/Apps/<app name>/nyc-exports`
- Infer Content Type: `No`

**2. Initialize variable**
- Name: `AdminEmails`
- Type: `String`
- Value: `you@gmail.com;colleague@example.com`

**3. Initialize variable**
- Name: `ExportFolderUrl`
- Type: `String`
- Value: `https://www.dropbox.com/home/Apps/<app name>/nyc-exports`

**4. Condition**
- Left: fx `endsWith(triggerOutputs()?['headers']?['x-ms-file-name'], '.json')`
- Operator: `is equal to`
- Right: fx `true`
- *False* branch → **Terminate**, Status: `Cancelled`

**5. Scope**, title `Try`, below the Condition. Steps 6-12 go inside it.

**6. Parse JSON**, title `Parse JSON`
- Content: fx `json(base64ToString(triggerBody()?['$content']))`
- Schema: contents of `power_automate/parse_json_schema.json`

**7. Select**, title `Select`
- From: fx `take(body('Parse_JSON')?['rows'], 5)`
- Map (key | value, each value fx):

  | Key | Value |
  |---|---|
  | `Date` | `item()?['date']` |
  | `Trips` | `formatNumber(item()?['trips'], 'N0', 'en-US')` |
  | `Revenue USD` | `if(equals(item()?['revenue_usd'], null), '–', formatNumber(item()?['revenue_usd'], 'C0', 'en-US'))` |
  | `Revenue EUR` | `if(equals(item()?['revenue_eur'], null), '–', concat('€', formatNumber(item()?['revenue_eur'], 'N0', 'en-US')))` |
  | `PM2.5` | `if(equals(item()?['avg_pm25'], null), '–', formatNumber(item()?['avg_pm25'], 'N1', 'en-US'))` |
  | `Temp °C` | `if(equals(item()?['avg_temperature_celsius'], null), '–', formatNumber(item()?['avg_temperature_celsius'], 'N1', 'en-US'))` |

**8. Create HTML table**, title `Create HTML table`
- From: fx `body('Select')`
- Columns: `Automatic`

**9. Compose**, title `Styled_table`
- Inputs: fx
  ```
  replace(replace(replace(body('Create_HTML_table'), '<table>', '<table style="border-collapse:collapse;font-family:Segoe UI,Arial,sans-serif;font-size:14px">'), '<th>', '<th style="border:1px solid #c8c8c8;padding:6px 10px;background:#1f4e79;color:#ffffff;text-align:left">'), '<td>', '<td style="border:1px solid #c8c8c8;padding:6px 10px;text-align:right">')
  ```

**10. Compose**, title `Email_body`
- Inputs: contents of `power_automate/email_body.html`

**11. Send an email notification (V3)**
- To: dynamic content `AdminEmails`
- Subject: fx `concat('NYC insights ', body('Parse_JSON')?['period']?['start'], ' – ', body('Parse_JSON')?['period']?['end'])`
- Body: dynamic content *Outputs* of `Email_body`

**12. Send me a mobile notification**
- Text: fx `concat('New export: ', triggerOutputs()?['headers']?['x-ms-file-name'], ', ', string(body('Parse_JSON')?['row_count']), ' days')`
- Link: fx `concat(variables('ExportFolderUrl'), '?preview=', encodeUriComponent(triggerOutputs()?['headers']?['x-ms-file-name']))`
- Link label: `Open file`

**13. Scope**, title `Catch`, below `Try`. Steps 14-16 go inside it.
- Settings → Run after `Try`: `has failed`, `has timed out` (untick `is successful`)

**14. Filter array**, title `Filter array`
- From: fx `result('Try')`
- Left: fx `item()?['status']`
- Operator: `is equal to`
- Right: `Failed`

**15. Compose**, title `Failure_body`
- Inputs: contents of `power_automate/failure_email_body.html`

**16. Send an email notification (V3)**
- To: dynamic content `AdminEmails`
- Subject: `NYC export notification failed`
- Body: dynamic content *Outputs* of `Failure_body`

## 4. Versioning and test

1. Run **Actions → Snapshot export → Run workflow**. Done when one email with the first 5 rows and one phone
   notification arrive.
2. **My flows → NYC export notification → Export → Package (.zip)**, save it as
   `power_automate/nyc_export_notification.zip`. The package holds the flow definition, not the connections; on
   import, map each connection (Dropbox, Mail, Notifications) to one in the target environment and set both variables
   again.
3. Add screenshots of the received email and notification next to it (`power_automate/email.png`,
   `power_automate/notification.png`), with the recipient addresses blurred.
