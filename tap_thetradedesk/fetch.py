"""Read one partner's entities from The Trade Desk and shape them as Fivetran's tables.

A PartnerReader reads each kind of entity once (advertisers, campaigns, ad groups, creatives, bid
lists, MyReports) and only when a selected table needs it; every table built from it is kept until
the tap is done with the partner. Per-advertiser reads run side by side (max_workers).

Fields The Trade Desk no longer returns (IndustryCategoryId on advertisers since TTD retired
industry categories, the pre-Kokai campaign settings) load as null, as Fivetran's would now.
"""

from __future__ import annotations

import json
import logging
import re
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from typing import Any, Callable

from tap_thetradedesk.client import TTDClient, TTDRequestError

BOTH = ["Available", "Archived"]

# Which entity read each table needs.
NEEDS: dict[str, str] = {
    "partner": "partner",
    "partner_associated_bid_list": "partner",
    "advertiser": "advertisers",
    "advertiser_category": "advertisers",
    "category_mapping": "advertisers",
    "advertiser_custom_label": "advertisers",
    "advertiser_keyword": "advertisers",
    "advertiser_assigned_brand": "advertisers",
    "advertiser_candidate_profile": "advertisers",
    "advertiser_default_bid_list": "advertisers",
    "advertiser_associated_bid_list": "advertisers",
    "campaign": "campaigns",
    "campaign_flight": "campaigns",
    "campaign_conversion_reporting_column": "campaigns",
    "campaign_default_bid_list": "campaigns",
    "campaign_associated_bid_list": "campaigns",
    "ad_group": "ad_groups",
    "creative": "creatives",
    "bid_list": "bid_lists",
    "bid_list_dimension": "bid_lists",
    "report_template_header": "report_templates",
    "report_schedule": "report_schedules",
    "report_execution": "report_executions",
}


def snake(name: str) -> str:
    """Fivetran's column names: a break before an upper case letter that follows a lower case one,
    and before a digit (CustomCPAClickWeight -> custom_cpaclick_weight, FileLocationInS3 ->
    file_location_in_s_3, BaseBidCPMInAdvertiserCurrency -> base_bid_cpmin_advertiser_currency)."""
    name = re.sub(r"(?<=[a-z0-9])(?=[A-Z])", "_", name)
    name = re.sub(r"(?<=[A-Za-z])(?=[0-9])", "_", name)
    return name.lower()


def to_date(value: Any) -> str | None:
    """'2026-07-27T04:00:00' -> '2026-07-27' (TTD's UTC date-times as Fivetran's LocalDate)."""
    if not value or not isinstance(value, str):
        return None
    return value[:10] if re.match(r"^\d{4}-\d{2}-\d{2}", value) else None


def to_timestamp(value: Any) -> str | None:
    """TTD's UTC date-times ('2026-07-23T14:19:10.09', '...2181571Z') as RFC 3339 in UTC."""
    if not value or not isinstance(value, str):
        return None
    m = re.match(r"^(\d{4}-\d{2}-\d{2})[T ](\d{2}:\d{2}:\d{2})(?:\.(\d+))?(Z|[+-]\d{2}:?\d{2})?$", value)
    if not m:
        return None
    day, clock, frac, tz = m.groups()
    parsed = datetime.fromisoformat(f"{day}T{clock}.{(frac or '0')[:6].ljust(6, '0')}{_tz(tz)}")
    return parsed.astimezone(timezone.utc).isoformat()


def _tz(tz: str | None) -> str:
    if not tz or tz == "Z":
        return "+00:00"
    return tz if ":" in tz else f"{tz[:3]}:{tz[3:]}"


def _amount(value: Any) -> float | None:
    return value.get("Amount") if isinstance(value, dict) else None


def _json(value: Any) -> str | None:
    return json.dumps(value) if value not in (None, []) else None


def _country_name(code: Any) -> str | None:
    if not code:
        return None
    try:
        import pycountry  # noqa: PLC0415 - only when an advertiser names a country

        found = pycountry.countries.get(alpha_2=str(code).upper())
    except (ImportError, KeyError, LookupError):
        return None
    return getattr(found, "name", None) if found else None


def _label(value: Any) -> str | None:
    """A custom label / brand entry: a string, or an object with a name."""
    if isinstance(value, str):
        return value
    if isinstance(value, dict):
        for key in ("Name", "CustomLabelName", "BrandName", "Label", "Value"):
            if value.get(key):
                return str(value[key])
    return None


def _first_attributes(creative: dict[str, Any]) -> dict[str, Any]:
    """The creative type's own attributes object (ImageAttributes, ThirdPartyTagAttributes, ...)."""
    for key, value in creative.items():
        if key.endswith("Attributes") and isinstance(value, dict):
            return value
    return {}


class PartnerReader:
    """One partner's tables, read lazily and kept for the tap's pass."""

    def __init__(
        self,
        client: TTDClient,
        partner_id: str,
        *,
        max_workers: int = 8,
        logger: logging.Logger | None = None,
        now: Callable[[], datetime] = lambda: datetime.now(timezone.utc),
    ) -> None:
        self.client = client
        self.partner_id = partner_id
        self.max_workers = max(1, int(max_workers))
        self.logger = logger or logging.getLogger("tap-thetradedesk")
        self.now = now
        self._tables: dict[str, list[dict[str, Any]]] = {}
        self._loaded: set[str] = set()
        self._advertisers: list[dict[str, Any]] | None = None
        self._campaigns: list[dict[str, Any]] | None = None
        self.timings: dict[str, float] = {}

    # --- public --------------------------------------------------------------------------------

    def rows(self, table: str) -> list[dict[str, Any]]:
        need = NEEDS[table]
        if need not in self._loaded:
            started = time.monotonic()
            getattr(self, f"_load_{need}")()
            self._loaded.add(need)
            self.timings[need] = round(time.monotonic() - started, 1)
            self.logger.info(
                "TTD partner %s: read %s in %.1fs (%s)",
                self.partner_id,
                need,
                self.timings[need],
                ", ".join(f"{t} {len(self._tables.get(t, []))}" for t, n in NEEDS.items() if n == need),
            )
        rows = self._tables.get(table, [])
        if table != "partner":
            for row in rows:
                row.setdefault("partner_id", self.partner_id)
        return rows

    # --- helpers -------------------------------------------------------------------------------

    def _add(self, table: str, row: dict[str, Any]) -> None:
        self._tables.setdefault(table, []).append(row)

    def _per_advertiser(self, fn: Callable[[str], list[dict[str, Any]]]) -> list[tuple[str, list[dict[str, Any]]]]:
        """fn(advertiser_id) for every advertiser, side by side; any failure fails the partner (its
        tables are replaced as a whole, so a partial read must not load)."""
        ids = [a["AdvertiserId"] for a in self.advertisers()]
        with ThreadPoolExecutor(max_workers=self.max_workers) as pool:
            return list(zip(ids, pool.map(fn, ids)))

    def advertisers(self) -> list[dict[str, Any]]:
        if self._advertisers is None:
            self._advertisers = list(
                self.client.query("/advertiser/query/partner", {"PartnerId": self.partner_id, "Availabilities": BOTH})
            )
        return self._advertisers

    def campaigns(self) -> list[dict[str, Any]]:
        if self._campaigns is None:
            found = self._per_advertiser(
                lambda aid: list(self.client.query("/campaign/query/advertiser", {"AdvertiserId": aid, "Availabilities": BOTH}))
            )
            self._campaigns = [c for _, items in found for c in items]
        return self._campaigns

    # --- loaders -------------------------------------------------------------------------------

    def _load_partner(self) -> None:
        found = [p for p in self.client.query("/partner/query", {}) if p.get("PartnerId") == self.partner_id]
        if not found:
            try:
                found = [self.client.get(f"/partner/{self.partner_id}")]
            except TTDRequestError as exc:
                raise TTDRequestError("GET", f"/partner/{self.partner_id}", exc.status, "the sign-in can't read this partner") from None
        partner = found[0]
        self._add("partner", {"id": partner.get("PartnerId"), "partner_name": partner.get("PartnerName")})
        for bid in partner.get("AssociatedBidLists") or []:
            self._add(
                "partner_associated_bid_list",
                {
                    "bid_list_id": str(bid.get("BidListId")),
                    "is_default_for_dimension": bid.get("IsDefaultForDimension"),
                    "is_enabled": bid.get("IsEnabled"),
                },
            )

    def _load_advertisers(self) -> None:
        categories: dict[int, dict[str, Any]] = {}
        mappings: dict[tuple[int, int], dict[str, Any]] = {}
        for adv in self.advertisers():
            aid = adv["AdvertiserId"]
            category = adv.get("AdvertiserCategory") or {}
            audience = adv.get("AdvertiserAudienceSettings") or {}
            self._add(
                "advertiser",
                {
                    "id": aid,
                    "category_id": category.get("CategoryId"),
                    "partner_id": adv.get("PartnerId") or self.partner_id,
                    "advertiser_name": adv.get("AdvertiserName"),
                    "attribution_click_lookback_window_in_seconds": adv.get("AttributionClickLookbackWindowInSeconds"),
                    "attribution_impression_lookback_window_in_seconds": adv.get("AttributionImpressionLookbackWindowInSeconds"),
                    "availability": adv.get("Availability"),
                    "click_dedup_window_in_seconds": adv.get("ClickDedupWindowInSeconds"),
                    "conversion_dedup_window_in_seconds": adv.get("ConversionDedupWindowInSeconds"),
                    "currency_code": adv.get("CurrencyCode"),
                    "default_right_media_offer_type_id": adv.get("DefaultRightMediaOfferTypeId"),
                    "description": adv.get("Description"),
                    "domain_address": adv.get("DomainAddress"),
                    "ignore_referral_url_in_conversion": adv.get("IgnoreReferralUrlInConversion"),
                    "industry_category_id": adv.get("IndustryCategoryId"),
                    "is_audience_booster_enabled": audience.get("AudienceBoosterEnabled"),
                    "is_audience_excluder_enabled": audience.get("AudienceExcluderEnabled"),
                    "is_ballot_measure": adv.get("IsBallotMeasure"),
                    "is_candidate_election": adv.get("IsCandidateElection"),
                    "logo_url": adv.get("LogoURL"),
                    "name_dsa": adv.get("AdvertiserNameDsa"),
                    "payer_name_dsa": adv.get("PayerNameDsa"),
                    "vetting_status": adv.get("VettingStatus"),
                    "country_short_name": adv.get("Country"),
                    "country_long_name": _country_name(adv.get("Country")),
                },
            )
            if category.get("CategoryId") is not None:
                cid = category["CategoryId"]
                categories[cid] = {
                    "id": cid,
                    "name": category.get("CategoryName"),
                    "taxonomy_id": _str(category.get("CategoryTaxonomyId")),
                    "taxonomy_name": category.get("CategoryTaxonomyName"),
                    "taxonomy_version": _str(category.get("CategoryTaxonomyVersion")),
                }
                for index, mapping in enumerate(category.get("Mappings") or []):
                    mappings[(cid, index)] = {
                        "index": index,
                        "category_id": cid,
                        "external_id": _str(mapping.get("ExternalId")),
                        "taxonomy_id": _str(mapping.get("CategoryTaxonomyId")),
                    }
            for name in {_label(x) for x in adv.get("CustomLabels") or []} - {None}:
                self._add("advertiser_custom_label", {"name": name, "advertiser_id": aid})
            for keyword in dict.fromkeys(k for k in adv.get("Keywords") or [] if isinstance(k, str)):
                self._add("advertiser_keyword", {"keyword": keyword, "advertiser_id": aid})
            for brand in adv.get("AssignedBrands") or adv.get("Brands") or []:
                name = _label(brand)
                if name:
                    owner = brand.get("Owner") if isinstance(brand, dict) else None
                    self._add("advertiser_assigned_brand", {"name": name, "advertiser_id": aid, "owner": _str(owner)})
            for profile in adv.get("CandidateProfiles") or []:
                row = {snake(k): _str(v) for k, v in profile.items() if not isinstance(v, (dict, list))}
                row["political_data_id"] = _str(profile.get("PoliticalDataId"))
                row["advertiser_id"] = aid
                self._add("advertiser_candidate_profile", row)
            for bid in adv.get("DefaultBidLists") or []:
                self._add("advertiser_default_bid_list", {"advertiser_id": aid, "bid_list_id": str(bid.get("BidListId"))})
            for bid in adv.get("AssociatedBidLists") or []:
                self._add(
                    "advertiser_associated_bid_list",
                    {
                        "advertiser_id": aid,
                        "bid_list_id": str(bid.get("BidListId")),
                        "is_default_for_dimension": bid.get("IsDefaultForDimension"),
                        "is_enabled": bid.get("IsEnabled"),
                    },
                )
        self._tables["advertiser_category"] = list(categories.values())
        self._tables["category_mapping"] = list(mappings.values())

    def _load_campaigns(self) -> None:
        for camp in self.campaigns():
            cid = camp["CampaignId"]
            self._add(
                "campaign",
                {
                    "id": cid,
                    "advertiser_id": camp.get("AdvertiserId"),
                    "auto_allocator_enabled": camp.get("AutoAllocatorEnabled"),
                    "auto_prioritization_enabled": camp.get("AutoPrioritizationEnabled"),
                    "availability": camp.get("Availability"),
                    "budget_in_impressions": camp.get("BudgetInImpressions"),
                    "campaign_name": camp.get("CampaignName"),
                    "campaign_type": camp.get("CampaignType"),
                    "created_at_utc": to_date(camp.get("CreatedAtUTC")),
                    "custom_cpaclick_weight": camp.get("CustomCPAClickWeight"),
                    "custom_cpatype": camp.get("CustomCPAType"),
                    "custom_cpaviewthrough_weight": camp.get("CustomCPAViewthroughWeight"),
                    "daily_budget_in_impressions": camp.get("DailyBudgetInImpressions"),
                    "deprecate_household_targeting_and_attribution": camp.get("DeprecateHouseholdTargetingAndAttribution"),
                    "description": camp.get("Description"),
                    "end_date": to_date(camp.get("EndDate")),
                    "include_defaults_from_advertiser": camp.get("IncludeDefaultsFromAdvertiser"),
                    "is_ballot_measure": camp.get("IsBallotMeasure"),
                    "minimum_ad_group_spend_in_advertiser_currency": camp.get("MinimumAdGroupSpendInAdvertiserCurrency"),
                    "objective": camp.get("Objective"),
                    "pacing_mode": camp.get("PacingMode"),
                    "primary_channel": camp.get("PrimaryChannel"),
                    "start_date": to_date(camp.get("StartDate")),
                    "timezone": camp.get("TimeZone"),
                },
            )
            for flight in camp.get("CampaignFlights") or []:
                self._add(
                    "campaign_flight",
                    {
                        "id": _str(flight.get("CampaignFlightId")),
                        "campaign_id": flight.get("CampaignId") or cid,
                        "budget_in_advertiser_currency": flight.get("BudgetInAdvertiserCurrency"),
                        "budget_in_impressions": flight.get("BudgetInImpressions"),
                        "daily_target_in_advertiser_currency": flight.get("DailyTargetInAdvertiserCurrency"),
                        "daily_target_in_impressions": flight.get("DailyTargetInImpressions"),
                        "end_date_exclusive_utc": to_date(flight.get("EndDateExclusiveUTC")),
                        "start_date_inclusive_utc": to_date(flight.get("StartDateInclusiveUTC")),
                    },
                )
            for column in camp.get("CampaignConversionReportingColumns") or []:
                self._add(
                    "campaign_conversion_reporting_column",
                    {
                        "reporting_column_id": column.get("ReportingColumnId"),
                        "tracking_tag_id": column.get("TrackingTagId"),
                        "campaign_id": cid,
                        "cross_device_attribution_model_id": column.get("CrossDeviceAttributionModelId"),
                        "include_in_custom_cpa": column.get("IncludeInCustomCPA"),
                        "tracking_tag_name": column.get("TrackingTagName"),
                        "weight": column.get("Weight"),
                    },
                )
            for bid in camp.get("DefaultBidLists") or []:
                self._add("campaign_default_bid_list", {"bid_list_id": str(bid.get("BidListId")), "campaign_id": cid})
            for bid in camp.get("AssociatedBidLists") or []:
                self._add(
                    "campaign_associated_bid_list",
                    {
                        "bid_list_id": str(bid.get("BidListId")),
                        "campaign_id": cid,
                        "is_default_for_dimension": bid.get("IsDefaultForDimension"),
                        "is_enabled": bid.get("IsEnabled"),
                    },
                )

    def _load_ad_groups(self) -> None:
        flights = {
            str(f.get("CampaignFlightId")): f for c in self.campaigns() for f in c.get("CampaignFlights") or []
        }
        found = self._per_advertiser(
            lambda aid: list(self.client.query("/adgroup/query/advertiser", {"AdvertiserId": aid, "Availabilities": BOTH}))
        )
        for aid, groups in found:
            for group in groups:
                rtb = group.get("RTBAttributes") or {}
                budget = rtb.get("BudgetSettings") or {}
                goal = rtb.get("ROIGoal") or {}
                goal_type, goal_target = next(((k, v) for k, v in goal.items() if v is not None), (None, None))
                current = self._current_flight(budget.get("AdGroupFlights") or [], flights)
                category = group.get("IndustryCategory") or {}
                self._add(
                    "ad_group",
                    {
                        "id": group.get("AdGroupId"),
                        "advertiser_id": aid,
                        "campaign_id": group.get("CampaignId"),
                        "base_bid_cpmin_advertiser_currency": _amount(rtb.get("BaseBidCPM")),
                        "budget_in_impressions": budget.get("BudgetInImpressions"),
                        "budget_spend_priority": group.get("BudgetSpendPriority"),
                        "channel": group.get("ChannelId"),
                        "created_at": to_timestamp(group.get("CreatedAtUTC")),
                        "current_flight_allocation_in_advertiser_currency": current.get("BudgetInAdvertiserCurrency"),
                        "current_flight_allocation_type": current.get("AllocationType") or (budget.get("AllocationType") if current else None),
                        "current_flight_daily_target_in_advertiser_currency": current.get("DailyTargetInAdvertiserCurrency"),
                        "current_flight_daily_target_in_impressions": current.get("DailyTargetInImpressions"),
                        "description": group.get("Description"),
                        "funnel_location": group.get("FunnelLocation"),
                        "industry_category_id": group.get("IndustryCategoryId") or category.get("CategoryId"),
                        "industry_category_name": group.get("IndustryCategoryName") or category.get("CategoryName"),
                        "industry_sub_category_id": group.get("IndustrySubCategoryId"),
                        "industry_sub_category_name": group.get("IndustrySubCategoryName"),
                        "is_archived": group.get("Availability") == "Archived" if group.get("Availability") else None,
                        "is_enabled": group.get("IsEnabled"),
                        "is_ipresolution_enabled": group.get("IsIPResolutionEnabled"),
                        "is_non_decisioned": group.get("IsNonDecisioned"),
                        "is_programmatic_guaranteed": group.get("IsProgrammaticGuaranteed"),
                        "is_targeting_default_on_deals": group.get("IsTargetingDefaultOnDeals"),
                        "last_updated": to_timestamp(group.get("LastUpdatedAtUTC")),
                        "market_type": group.get("MarketType"),
                        "max_bid_cpmin_advertiser_currency": _amount(rtb.get("MaxBidCPM")),
                        "name": group.get("AdGroupName"),
                        "roi_goal_target": goal_target if isinstance(goal_target, (int, float)) else None,
                        "roi_goal_type": goal_type,
                        "status": group.get("Status") or group.get("Availability"),
                    },
                )

    def _current_flight(self, ad_group_flights: list[dict[str, Any]], flights: dict[str, dict[str, Any]]) -> dict[str, Any]:
        """The ad group's allocation for the campaign flight running now; with none running, the
        one that ended last; with none ended, the next one."""
        today = self.now().strftime("%Y-%m-%dT%H:%M:%S")
        dated = []
        for alloc in ad_group_flights:
            flight = flights.get(str(alloc.get("CampaignFlightId"))) or {}
            start = flight.get("StartDateInclusiveUTC") or ""
            end = flight.get("EndDateExclusiveUTC") or "9999"
            dated.append((start, end, alloc))
        if not dated:
            return {}
        running = [d for d in dated if d[0] <= today < d[1]]
        if running:
            return running[0][2]
        ended = sorted((d for d in dated if d[1] <= today), key=lambda d: d[1])
        if ended:
            return ended[-1][2]
        return sorted(dated, key=lambda d: d[0])[0][2]

    def _load_creatives(self) -> None:
        found = self._per_advertiser(
            lambda aid: list(self.client.query("/creative/query/advertiser", {"AdvertiserId": aid, "Availabilities": BOTH}))
        )
        for aid, creatives in found:
            for creative in creatives:
                attrs = _first_attributes(creative)
                audits = [a for a in creative.get("CreativeAuditStatuses") or [] if (a.get("AuditStatus") or "").lower() == "approved"]
                labels = [_label(x) for x in creative.get("CustomLabels") or creative.get("Labels") or []]
                ad_format = creative.get("AdFormat") or {}
                self._add(
                    "creative",
                    {
                        "id": creative.get("CreativeId"),
                        "advertiser_id": creative.get("AdvertiserId") or aid,
                        "ad_format_height": ad_format.get("Height") or attrs.get("Height"),
                        "ad_format_id": _str(ad_format.get("AdFormatId")),
                        "ad_format_name": ad_format.get("AdFormatName") or ad_format.get("Name"),
                        "ad_format_width": ad_format.get("Width") or attrs.get("Width"),
                        "approved_by": ", ".join(a["CreativeAuditor"] for a in audits if a.get("CreativeAuditor")) or None,
                        "created_at": to_timestamp(creative.get("CreatedAtUTC")),
                        "description": creative.get("Description"),
                        "flight_end": to_timestamp(creative.get("FlightEndDateUTC")),
                        "flight_start": to_timestamp(creative.get("FlightStartDateUTC")),
                        "flight_time_zone": creative.get("FlightTimeZone"),
                        "id_integer": creative.get("CreativeIdInteger"),
                        "is_archived": creative.get("Availability") == "Archived" if creative.get("Availability") else None,
                        "is_click_tracking_successful": creative.get("IsClickTrackingSuccessful"),
                        "labels": ", ".join(x for x in labels if x) or None,
                        "last_updated_at": to_timestamp(creative.get("LastUpdatedAtUTC")),
                        "name": creative.get("CreativeName"),
                        "share_link": creative.get("ShareLink"),
                        "tag_type_enum": creative.get("TagType") or attrs.get("TagType") or attrs.get("MraidVersion"),
                        "third_party_click_tracking_url": attrs.get("ThirdPartyClickTrackingUrl") or attrs.get("ClickthroughUrl"),
                        "type": creative.get("CreativeType"),
                    },
                )

    def _load_bid_lists(self) -> None:
        """Every bid list the partner, its advertisers and its campaigns name (associated or
        default), read one by one (GET /bidlist/{id}) side by side."""
        ids: dict[str, None] = {}
        for table in (
            "partner_associated_bid_list",
            "advertiser_default_bid_list",
            "advertiser_associated_bid_list",
            "campaign_default_bid_list",
            "campaign_associated_bid_list",
        ):
            for row in self.rows(table):
                ids[row["bid_list_id"]] = None
        with ThreadPoolExecutor(max_workers=self.max_workers) as pool:
            found = list(pool.map(lambda i: self.client.get(f"/bidlist/{i}"), ids))
        for bid in found:
            if not bid:
                continue
            bid_id = _str(bid.get("BidListId"))
            self._add(
                "bid_list",
                {
                    "id": bid_id,
                    "adjustment_type": bid.get("BidListAdjustmentType"),
                    "bid_list_type": bid.get("BidListType"),
                    "is_available_for_library_use": bid.get("IsAvailableForLibraryUse"),
                    "is_global": bid.get("IsGlobal"),
                    "name": bid.get("Name"),
                    "owner": bid.get("BidListOwner"),
                    "owner_id": _str(bid.get("BidListOwnerId")),
                    "resolution_type": bid.get("ResolutionType"),
                    "source": bid.get("BidListSource"),
                },
            )
            for index, dimension in enumerate(bid.get("BidListDimensions") or []):
                self._add("bid_list_dimension", {"index": index, "bid_list_id": bid_id, "dimension": dimension})

    def _load_report_templates(self) -> None:
        for template in self.client.query("/myreports/reporttemplateheader/query", {}):
            self._add(
                "report_template_header",
                {
                    "report_template_id": _str(template.get("ReportTemplateId")),
                    "created_by_user_name": template.get("CreatedByUserName"),
                    "format": template.get("Format"),
                    "name": template.get("Name"),
                    "type": template.get("Type"),
                },
            )

    def _load_report_schedules(self) -> None:
        for s in self.client.query("/myreports/reportschedule/query", {"PartnerIds": [self.partner_id]}):
            self._add(
                "report_schedule",
                {
                    "report_schedule_id": s.get("ReportScheduleId"),
                    "ad_group_filters": _json(s.get("AdGroupFilters")),
                    "advertiser_filters": _json(s.get("AdvertiserFilters")),
                    "campaign_filters": _json(s.get("CampaignFilters")),
                    "creation_date_utc": to_date(s.get("CreationDateUtc") or s.get("CreationDateUTC")),
                    "include_headers": s.get("IncludeHeaders"),
                    "is_completed": s.get("IsCompleted"),
                    "lookback_days": s.get("LookbackDays"),
                    "partner_filters": _json(s.get("PartnerFilters")),
                    "report_date_format": s.get("ReportDateFormat"),
                    "report_date_range": s.get("ReportDateRange"),
                    "report_end_date_exclusive": to_date(s.get("ReportEndDateExclusive")),
                    "report_file_format": s.get("ReportFileFormat"),
                    "report_frequency": s.get("ReportFrequency"),
                    "report_numeric_format": s.get("ReportNumericFormat"),
                    "report_schedule_name": s.get("ReportScheduleName"),
                    "report_schedule_status": s.get("ReportScheduleStatus"),
                    "report_start_date_inclusive": to_date(s.get("ReportStartDateInclusive")),
                    "report_template_id": s.get("ReportTemplateId"),
                    "requested_by_user_name": s.get("RequestedByUserName"),
                    "schedule_start_date": to_date(s.get("ScheduleStartDate")),
                    "timezone": s.get("TimeZone") or s.get("Timezone"),
                },
            )

    def _load_report_executions(self) -> None:
        # Download links (ReportDeliveries) are signed URLs: never loaded.
        for e in self.client.query("/myreports/reportexecution/query/partners", {"PartnerIds": [self.partner_id]}):
            self._add(
                "report_execution",
                {
                    "report_execution_id": e.get("ReportExecutionId"),
                    "report_schedule_id": e.get("ReportScheduleId"),
                    "disabled_reason": e.get("DisabledReason"),
                    "last_state_change_utc": to_date(e.get("LastStateChangeUTC")),
                    "report_end_date_exclusive": to_date(e.get("ReportEndDateExclusive")),
                    "report_execution_state": e.get("ReportExecutionState"),
                    "report_schedule_name": e.get("ReportScheduleName"),
                    "report_start_date_inclusive": to_date(e.get("ReportStartDateInclusive")),
                    "timezone": e.get("Timezone") or e.get("TimeZone"),
                },
            )


def _str(value: Any) -> str | None:
    return None if value is None else str(value)
