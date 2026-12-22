"""PartnerReader and TTDClient against canned The Trade Desk answers (no network)."""

from __future__ import annotations

import json
from datetime import datetime, timezone

import pytest
import requests_mock

from tap_thetradedesk import tables
from tap_thetradedesk.client import TTDAuthError, TTDClient, TTDRequestError
from tap_thetradedesk.fetch import PartnerReader, snake, to_date, to_timestamp
from tap_thetradedesk.tap import TapTheTradeDesk

API = "https://api.thetradedesk.com/v3"

ADVERTISER = {
    "PartnerId": "p1",
    "AdvertiserId": "a1",
    "AdvertiserName": "Acme",
    "CurrencyCode": "USD",
    "AttributionClickLookbackWindowInSeconds": 7776000,
    "AdvertiserCategory": {
        "CategoryId": 7908,
        "CategoryName": "Cancer",
        "CategoryTaxonomyId": 13,
        "CategoryTaxonomyName": "IAB Content Categories v2.2",
        "CategoryTaxonomyVersion": "2.2",
        "Mappings": [{"CategoryTaxonomyId": 2, "CategoryId": 84, "ExternalId": "IAB7"}],
    },
    "Keywords": ["k1", "k1", "k2"],
    "CustomLabels": [{"Name": "vip"}],
    "AdvertiserAudienceSettings": {"AudienceBoosterEnabled": True, "AudienceExcluderEnabled": False},
    "Country": "AE",
    "CandidateProfiles": [{"PoliticalDataId": "pd1", "CandidateName": "X", "FileLocationInS3": "s3://f"}],
    "DefaultBidLists": [{"BidListId": "b9"}],
    "AssociatedBidLists": [],
    "Availability": "Available",
}
CAMPAIGN = {
    "AdvertiserId": "a1",
    "CampaignId": "c1",
    "CampaignName": "Spring",
    "StartDate": "2026-07-27T04:00:00",
    "EndDate": "2026-08-23T16:00:00",
    "CreatedAtUTC": "2026-07-23T14:19:10.09",
    "CustomCPAType": "PixelWeighting",
    "TimeZone": "Etc/GMT",
    "Availability": "Archived",
    "CampaignFlights": [
        {"CampaignFlightId": 11, "CampaignId": "c1", "StartDateInclusiveUTC": "2026-07-27T04:00:00", "EndDateExclusiveUTC": "2026-08-23T16:00:00", "BudgetInAdvertiserCurrency": 2720.0},
        {"CampaignFlightId": 12, "CampaignId": "c1", "StartDateInclusiveUTC": "2026-08-23T16:00:00", "EndDateExclusiveUTC": "2026-09-30T00:00:00", "BudgetInAdvertiserCurrency": 100.0},
    ],
    "CampaignConversionReportingColumns": [
        {"TrackingTagId": "t1", "TrackingTagName": "Lead", "ReportingColumnId": 1, "IncludeInCustomCPA": False, "Weight": 1.0}
    ],
    "AssociatedBidLists": [{"BidListId": "b1", "IsEnabled": True, "IsDefaultForDimension": False}],
    "DefaultBidLists": [{"BidListId": "b2"}],
}
AD_GROUP = {
    "CampaignId": "c1",
    "AdGroupId": "g1",
    "AdGroupName": "Audio",
    "IsEnabled": True,
    "ChannelId": "Audio",
    "FunnelLocation": "Awareness",
    "Availability": "Archived",
    "CreatedAtUTC": "2026-07-23T14:30:40.983",
    "LastUpdatedAtUTC": "2026-07-23T14:30:40.983",
    "RTBAttributes": {
        "BudgetSettings": {
            "AdGroupFlights": [
                {"CampaignFlightId": 11, "BudgetInAdvertiserCurrency": 5.0, "DailyTargetInAdvertiserCurrency": 1.0, "AllocationType": "Minimum"},
                {"CampaignFlightId": 12, "BudgetInAdvertiserCurrency": 7.0, "DailyTargetInAdvertiserCurrency": 2.0, "AllocationType": "Fixed"},
            ]
        },
        "BaseBidCPM": {"Amount": 10.0, "CurrencyCode": "USD"},
        "MaxBidCPM": {"Amount": 18.0, "CurrencyCode": "USD"},
        "ROIGoal": {"VCRInPercent": 90.0},
    },
}
CREATIVE = {
    "AdvertiserId": "a1",
    "CreativeId": "cr1",
    "CreativeName": "Banner",
    "CreativeType": "Image",
    "ImageAttributes": {"Width": 300, "Height": 250, "ClickthroughUrl": "https://x"},
    "CreativeAuditStatuses": [{"CreativeAuditor": "Google", "AuditStatus": "approved"}, {"CreativeAuditor": "Viooh", "AuditStatus": None}],
    "Availability": "Available",
    "CreatedAtUTC": "2026-07-21T19:48:42.033",
    "FlightStartDateUTC": "2026-07-21T17:00:00",
}


def bid(i: str) -> dict:
    return {
        "BidListId": i,
        "Name": f"list {i}",
        "BidListType": "BidAdjustment",
        "BidListSource": "User",
        "BidListAdjustmentType": "TargetList",
        "ResolutionType": "ApplyMultiplyAdjustment",
        "BidListOwner": "Campaign",
        "BidListOwnerId": "c1",
        "IsGlobal": False,
        "IsAvailableForLibraryUse": False,
        "BidListDimensions": ["HasGeoSegmentId", "HasDomainFragmentId"],
    }


def page(items: list, total: int | None = -1) -> dict:
    body: dict = {"Result": items, "ResultCount": len(items)}
    if total is not None:
        body["TotalFilteredCount"] = len(items) if total == -1 else total
    return body


@pytest.fixture
def api():
    with requests_mock.Mocker() as m:
        m.post(f"{API}/authentication", json={"Token": "tok"})
        m.post(f"{API}/partner/query", json=page([{"PartnerId": "p1", "PartnerName": "Partner One", "AssociatedBidLists": [{"BidListId": "b3", "IsEnabled": True, "IsDefaultForDimension": True}]}]))
        m.post(f"{API}/advertiser/query/partner", json=page([ADVERTISER]))
        m.post(f"{API}/campaign/query/advertiser", json=page([CAMPAIGN]))
        m.post(f"{API}/adgroup/query/advertiser", json=page([AD_GROUP]))
        m.post(f"{API}/creative/query/advertiser", json=page([CREATIVE]))
        for i in ("b1", "b2", "b3", "b9"):
            m.get(f"{API}/bidlist/{i}", json=bid(i))
        m.post(f"{API}/myreports/reporttemplateheader/query", json=page([{"ReportTemplateId": 5, "Name": "T", "Type": "Standard", "Format": "Excel"}], None))
        m.post(
            f"{API}/myreports/reportschedule/query",
            json=page([{"ReportScheduleId": 9, "ReportScheduleName": "S", "CreationDateUtc": "2026-07-09T17:43:07.3", "AdGroupFilters": ["g1"], "TimeZone": "UTC", "ReportTemplateId": 5}], None),
        )
        m.post(
            f"{API}/myreports/reportexecution/query/partners",
            json=page([{"ReportExecutionId": 1, "ReportScheduleId": 9, "LastStateChangeUTC": "2026-07-20T20:39:19.977", "Timezone": "UTC", "ReportDeliveries": [{"DownloadURL": "https://secret"}]}]),
        )
        yield m


def reader(now: str = "2026-09-01T00:00:00") -> PartnerReader:
    client = TTDClient(login="l", password="p", sleep=lambda _s: None)
    return PartnerReader(client, "p1", max_workers=2, now=lambda: datetime.fromisoformat(now).replace(tzinfo=timezone.utc))


def test_snake_matches_fivetran_names():
    assert snake("CustomCPAClickWeight") == "custom_cpaclick_weight"
    assert snake("FileLocationInS3") == "file_location_in_s_3"
    assert snake("BaseBidCPMInAdvertiserCurrency") == "base_bid_cpmin_advertiser_currency"
    assert snake("IsIPResolutionEnabled") == "is_ipresolution_enabled"
    assert snake("CreatedAtUTC") == "created_at_utc"


def test_dates():
    assert to_date("2026-07-27T04:00:00") == "2026-07-27"
    assert to_timestamp("2026-07-23T14:19:10.09") == "2026-07-23T14:19:10.090000+00:00"
    assert to_timestamp("2026-12-23T00:42:04.2181571Z") == "2026-12-23T00:42:04.218157+00:00"
    assert to_date(None) is None


def test_every_table_has_the_fivetran_columns(api):
    r = reader()
    for table in tables.STREAMS:
        names = {c for c, _ in tables.columns(table)}
        for row in r.rows(table):
            assert set(row) <= names, (table, set(row) - names)


def test_advertiser_tables(api):
    r = reader()
    (adv,) = r.rows("advertiser")
    assert adv["id"] == "a1"
    assert adv["category_id"] == 7908
    assert adv["is_audience_booster_enabled"] is True
    assert adv["country_short_name"] == "AE"
    assert adv["country_long_name"] == "United Arab Emirates"
    assert r.rows("advertiser_category") == [
        {"id": 7908, "name": "Cancer", "taxonomy_id": "13", "taxonomy_name": "IAB Content Categories v2.2", "taxonomy_version": "2.2", "partner_id": "p1"}
    ]
    assert r.rows("category_mapping")[0] == {"index": 0, "category_id": 7908, "external_id": "IAB7", "taxonomy_id": "2", "partner_id": "p1"}
    assert [k["keyword"] for k in r.rows("advertiser_keyword")] == ["k1", "k2"]
    assert r.rows("advertiser_custom_label")[0]["name"] == "vip"
    (profile,) = r.rows("advertiser_candidate_profile")
    assert profile["political_data_id"] == "pd1"
    assert profile["file_location_in_s_3"] == "s3://f"
    assert profile["advertiser_id"] == "a1"
    assert r.rows("advertiser_default_bid_list")[0]["bid_list_id"] == "b9"


def test_campaign_tables(api):
    r = reader()
    (camp,) = r.rows("campaign")
    assert camp["start_date"] == "2026-07-27"
    assert camp["end_date"] == "2026-08-23"
    assert camp["created_at_utc"] == "2026-07-23"
    assert camp["custom_cpatype"] == "PixelWeighting"
    assert camp["timezone"] == "Etc/GMT"
    assert camp["availability"] == "Archived"
    assert [f["id"] for f in r.rows("campaign_flight")] == ["11", "12"]
    assert r.rows("campaign_conversion_reporting_column")[0]["tracking_tag_id"] == "t1"
    assert r.rows("campaign_default_bid_list")[0] == {"bid_list_id": "b2", "campaign_id": "c1", "partner_id": "p1"}
    assert r.rows("campaign_associated_bid_list")[0]["is_enabled"] is True


def test_ad_group_current_flight_and_goal(api):
    (group,) = reader("2026-09-01T00:00:00").rows("ad_group")
    assert group["advertiser_id"] == "a1"
    assert group["is_archived"] is True
    assert group["base_bid_cpmin_advertiser_currency"] == 10.0
    assert group["roi_goal_type"] == "VCRInPercent"
    assert group["roi_goal_target"] == 90.0
    # Flight 12 runs on 2026-09-01.
    assert group["current_flight_allocation_in_advertiser_currency"] == 7.0
    assert group["current_flight_allocation_type"] == "Fixed"
    # After every flight: the one that ended last.
    (later,) = reader("2027-01-01T00:00:00").rows("ad_group")
    assert later["current_flight_allocation_in_advertiser_currency"] == 7.0
    (before,) = reader("2026-01-01T00:00:00").rows("ad_group")
    assert before["current_flight_allocation_in_advertiser_currency"] == 5.0


def test_creative(api):
    (creative,) = reader().rows("creative")
    assert creative["ad_format_width"] == 300
    assert creative["approved_by"] == "Google"
    assert creative["type"] == "Image"
    assert creative["created_at"] == "2026-07-21T19:48:42.033000+00:00"


def test_bid_lists_from_every_owner(api):
    r = reader()
    assert sorted(b["id"] for b in r.rows("bid_list")) == ["b1", "b2", "b3", "b9"]
    dims = [d for d in r.rows("bid_list_dimension") if d["bid_list_id"] == "b1"]
    assert [(d["index"], d["dimension"]) for d in dims] == [(0, "HasGeoSegmentId"), (1, "HasDomainFragmentId")]


def test_reports_tables_never_keep_download_links(api):
    r = reader()
    (execution,) = r.rows("report_execution")
    assert "https://secret" not in json.dumps(execution)
    (schedule,) = r.rows("report_schedule")
    assert schedule["ad_group_filters"] == '["g1"]'
    assert schedule["creation_date_utc"] == "2026-07-09"
    assert r.rows("report_template_header")[0]["report_template_id"] == "5"


def test_partner_and_its_bid_lists(api):
    r = reader()
    assert r.rows("partner") == [{"id": "p1", "partner_name": "Partner One"}]
    assert r.rows("partner_associated_bid_list")[0]["bid_list_id"] == "b3"


def test_reads_each_entity_once(api):
    r = reader()
    for table in tables.STREAMS:
        r.rows(table)
    calls = [(q.method, q.path) for q in api.request_history]
    assert calls.count(("POST", "/v3/campaign/query/advertiser")) == 1
    assert calls.count(("POST", "/v3/advertiser/query/partner")) == 1
    assert calls.count(("POST", "/v3/authentication")) == 1


def test_paging_stops_at_total():
    with requests_mock.Mocker() as m:
        m.post(f"{API}/authentication", json={"Token": "tok"})
        m.post(
            f"{API}/advertiser/query/partner",
            [{"json": page([{"AdvertiserId": str(i)} for i in range(100)], 150)}, {"json": page([{"AdvertiserId": str(i)} for i in range(50)], 150)}],
        )
        client = TTDClient(login="l", password="p")
        assert len(list(client.query("/advertiser/query/partner", {"PartnerId": "p1"}))) == 150
        bodies = [q.json() for q in m.request_history if q.path.endswith("partner")]
        assert [b["PageStartIndex"] for b in bodies] == [0, 100]


def test_retries_429_then_succeeds():
    waits = []
    with requests_mock.Mocker() as m:
        m.post(f"{API}/authentication", json={"Token": "tok"})
        m.get(f"{API}/bidlist/1", [{"status_code": 429, "headers": {"Retry-After": "3"}, "json": {"Message": "slow down"}}, {"json": {"BidListId": "1"}}])
        client = TTDClient(login="l", password="p", sleep=waits.append)
        assert client.get("/bidlist/1") == {"BidListId": "1"}
        assert waits == [3.0]
        assert client.stats.summary()["retries"] == {"GET /bidlist/{id} 429": 1}


def test_refused_login_is_an_auth_error_without_secrets():
    with requests_mock.Mocker() as m:
        m.post(f"{API}/authentication", status_code=403, json={"Message": "bad"})
        client = TTDClient(login="someone@example.com", password="hunter2")
        with pytest.raises(TTDAuthError) as err:
            client.get("/partner/p1")
        assert "hunter2" not in str(err.value)
        assert "someone@example.com" not in str(err.value)


def test_api_token_skips_the_login():
    with requests_mock.Mocker() as m:
        m.get(f"{API}/bidlist/1", json={"BidListId": "1"})
        client = TTDClient(api_token="tok")
        client.get("/bidlist/1")
        assert m.request_history[0].headers["TTD-Auth"] == "tok"


def test_a_failing_advertiser_fails_the_partner(api):
    api.post(f"{API}/creative/query/advertiser", status_code=403, json={"Message": "no"})
    with pytest.raises(TTDRequestError):
        reader().rows("creative")


def test_tap_discovers_every_fivetran_table():
    tap = TapTheTradeDesk(config={"api_token": "x"}, parse_env_config=False)
    names = [s.name for s in tap.discover_streams()]
    assert names == tables.STREAMS
    assert len(names) == 23
    schema = tables.json_schema("campaign")
    assert schema["properties"]["start_date"] == {"type": ["string", "null"], "format": "date"}
    assert tables.key_properties("bid_list") == ["partner_id", "id"]
    assert tables.key_properties("partner") == ["id"]
