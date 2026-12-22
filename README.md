# tap-thetradedesk

Singer tap for The Trade Desk's entities, built with the Meltano Singer SDK. It writes Fivetran's
The Trade Desk entity tables with the same names and columns, for every partner the sign-in
reaches, plus a `partner_id` column on each table (`partner` keys on `id`).

Report data (MyReports downloads) is not read: only the report schedules, executions and template
headers, as Fivetran's tables. Download links are never loaded.

## Tables

| Table | From |
| --- | --- |
| partner, partner_associated_bid_list | `POST /partner/query` |
| advertiser, advertiser_category, category_mapping, advertiser_custom_label, advertiser_keyword, advertiser_assigned_brand, advertiser_candidate_profile, advertiser_default_bid_list, advertiser_associated_bid_list | `POST /advertiser/query/partner` |
| campaign, campaign_flight, campaign_conversion_reporting_column, campaign_default_bid_list, campaign_associated_bid_list | `POST /campaign/query/advertiser` |
| ad_group | `POST /adgroup/query/advertiser` |
| creative | `POST /creative/query/advertiser` |
| bid_list, bid_list_dimension | `GET /bidlist/{id}` for every bid list the partner, its advertisers and campaigns name |
| report_template_header | `POST /myreports/reporttemplateheader/query` |
| report_schedule | `POST /myreports/reportschedule/query` |
| report_execution | `POST /myreports/reportexecution/query/partners` |

Archived entities are included (`Availabilities: [Available, Archived]`). Fields The Trade Desk no
longer returns (for example advertisers' `IndustryCategoryId`) load as null.

Each entity is read once per partner and only when a selected table needs it; per-advertiser reads
run side by side (`max_workers`, default 8). 429 and 5xx answers are retried (Retry-After, else
backoff); a call that still fails fails the run. At the end the tap logs one `TTD calls:` line:
calls by endpoint and status, retries, and each partner's read times.

## Config

| Setting | |
| --- | --- |
| `api_token` | A Trade Desk API token (sent as `TTD-Auth`). Or: |
| `api_login`, `api_password` | An API login and password (`POST /v3/authentication`). |
| `partner_ids` | Partners to read. Default: every partner the sign-in reaches. |
| `max_workers` | Advertiser reads side by side (default 8). |

## Tests

```bash
uv sync && uv run pytest -q
```
