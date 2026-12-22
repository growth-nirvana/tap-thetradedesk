"""The tables this tap writes: Fivetran's The Trade Desk entity tables, same names and columns.

Every table also carries partner_id (the partner whose pass read it), except partner itself (its
id is the partner). Types follow Fivetran's: LocalDate -> date, Instant -> date-time.
"""

from __future__ import annotations

from typing import Any

S, I, N, B, D, T = "string", "integer", "number", "boolean", "date", "date-time"


def _cols(spec: str) -> list[tuple[str, str]]:
    out = []
    for part in spec.split():
        name, kind = part.split(":")
        out.append((name, {"s": S, "i": I, "n": N, "b": B, "d": D, "t": T}[kind]))
    return out


# name -> (key columns, columns in Fivetran's order). partner_id is added after the keys.
TABLES: dict[str, tuple[list[str], list[tuple[str, str]]]] = {
    "partner": (["id"], _cols("id:s partner_name:s")),
    "partner_associated_bid_list": (
        ["partner_id", "bid_list_id"],
        _cols("bid_list_id:s is_default_for_dimension:b is_enabled:b"),
    ),
    "advertiser": (
        ["id"],
        _cols(
            "id:s category_id:i advertiser_name:s attribution_click_lookback_window_in_seconds:i "
            "attribution_impression_lookback_window_in_seconds:i availability:s click_dedup_window_in_seconds:i "
            "conversion_dedup_window_in_seconds:i currency_code:s default_right_media_offer_type_id:i description:s "
            "domain_address:s ignore_referral_url_in_conversion:b industry_category_id:i is_audience_booster_enabled:b "
            "is_audience_excluder_enabled:b is_ballot_measure:b is_candidate_election:b logo_url:s name_dsa:s "
            "payer_name_dsa:s vetting_status:s country_short_name:s country_long_name:s"
        ),
    ),
    "advertiser_category": (["id"], _cols("id:i name:s taxonomy_id:s taxonomy_name:s taxonomy_version:s")),
    "category_mapping": (["category_id", "index"], _cols("index:i category_id:i external_id:s taxonomy_id:s")),
    "advertiser_custom_label": (["advertiser_id", "name"], _cols("name:s advertiser_id:s")),
    "advertiser_keyword": (["advertiser_id", "keyword"], _cols("keyword:s advertiser_id:s")),
    "advertiser_assigned_brand": (["advertiser_id", "name"], _cols("name:s advertiser_id:s owner:s")),
    "advertiser_candidate_profile": (
        ["political_data_id"],
        _cols(
            "political_data_id:s advertiser_id:s audience_description:s candidate_name:s disclaimer_notice:s "
            "election_state:s federal_verification_id:s file_location_in_s_3:s geo_description:s "
            "paying_entity_address:s paying_entity_email_address:s paying_entity_executive_name:s "
            "paying_entity_executive_title:s paying_entity_name:s state_verification_id:s"
        ),
    ),
    "advertiser_default_bid_list": (["advertiser_id", "bid_list_id"], _cols("advertiser_id:s bid_list_id:s")),
    "advertiser_associated_bid_list": (
        ["advertiser_id", "bid_list_id"],
        _cols("advertiser_id:s bid_list_id:s is_default_for_dimension:b is_enabled:b"),
    ),
    "campaign": (
        ["id"],
        _cols(
            "id:s advertiser_id:s auto_allocator_enabled:b auto_prioritization_enabled:b availability:s "
            "budget_in_impressions:i campaign_name:s campaign_type:s created_at_utc:d custom_cpaclick_weight:n "
            "custom_cpatype:s custom_cpaviewthrough_weight:n daily_budget_in_impressions:i "
            "deprecate_household_targeting_and_attribution:b description:s end_date:d "
            "include_defaults_from_advertiser:b is_ballot_measure:b minimum_ad_group_spend_in_advertiser_currency:n "
            "objective:s pacing_mode:s primary_channel:s start_date:d timezone:s"
        ),
    ),
    "campaign_flight": (
        ["id"],
        _cols(
            "id:s campaign_id:s budget_in_advertiser_currency:n budget_in_impressions:i "
            "daily_target_in_advertiser_currency:n daily_target_in_impressions:i end_date_exclusive_utc:d "
            "start_date_inclusive_utc:d"
        ),
    ),
    "campaign_conversion_reporting_column": (
        ["campaign_id", "reporting_column_id", "tracking_tag_id"],
        _cols(
            "reporting_column_id:i tracking_tag_id:s campaign_id:s cross_device_attribution_model_id:s "
            "include_in_custom_cpa:b tracking_tag_name:s weight:n"
        ),
    ),
    "campaign_default_bid_list": (["campaign_id", "bid_list_id"], _cols("bid_list_id:s campaign_id:s")),
    "campaign_associated_bid_list": (
        ["campaign_id", "bid_list_id"],
        _cols("bid_list_id:s campaign_id:s is_default_for_dimension:b is_enabled:b"),
    ),
    "ad_group": (
        ["id"],
        _cols(
            "id:s advertiser_id:s campaign_id:s base_bid_cpmin_advertiser_currency:n budget_in_impressions:i "
            "budget_spend_priority:i channel:s created_at:t current_flight_allocation_in_advertiser_currency:n "
            "current_flight_allocation_type:s current_flight_daily_target_in_advertiser_currency:n "
            "current_flight_daily_target_in_impressions:i description:s funnel_location:s industry_category_id:i "
            "industry_category_name:s industry_sub_category_id:i industry_sub_category_name:s is_archived:b "
            "is_enabled:b is_ipresolution_enabled:b is_non_decisioned:b is_programmatic_guaranteed:b "
            "is_targeting_default_on_deals:b last_updated:t market_type:s max_bid_cpmin_advertiser_currency:n "
            "name:s roi_goal_target:n roi_goal_type:s status:s"
        ),
    ),
    "creative": (
        ["id"],
        _cols(
            "id:s advertiser_id:s ad_format_height:i ad_format_id:s ad_format_name:s ad_format_width:i "
            "approved_by:s created_at:t description:s flight_end:t flight_start:t flight_time_zone:s id_integer:i "
            "is_archived:b is_click_tracking_successful:b labels:s last_updated_at:t name:s share_link:s "
            "tag_type_enum:s third_party_click_tracking_url:s type:s"
        ),
    ),
    "bid_list": (
        ["id"],
        _cols(
            "id:s adjustment_type:s bid_list_type:s is_available_for_library_use:b is_global:b name:s owner:s "
            "owner_id:s resolution_type:s source:s"
        ),
    ),
    "bid_list_dimension": (["bid_list_id", "index"], _cols("index:i bid_list_id:s dimension:s")),
    "report_template_header": (
        ["report_template_id"],
        _cols("report_template_id:s created_by_user_name:s format:s name:s type:s"),
    ),
    "report_schedule": (
        ["report_schedule_id"],
        _cols(
            "report_schedule_id:i ad_group_filters:s advertiser_filters:s campaign_filters:s creation_date_utc:d "
            "include_headers:b is_completed:b lookback_days:i partner_filters:s report_date_format:s "
            "report_date_range:s report_end_date_exclusive:d report_file_format:s report_frequency:s "
            "report_numeric_format:s report_schedule_name:s report_schedule_status:s report_start_date_inclusive:d "
            "report_template_id:i requested_by_user_name:s schedule_start_date:d timezone:s"
        ),
    ),
    "report_execution": (
        ["report_execution_id"],
        _cols(
            "report_execution_id:i report_schedule_id:i disabled_reason:s last_state_change_utc:d "
            "report_end_date_exclusive:d report_execution_state:s report_schedule_name:s "
            "report_start_date_inclusive:d timezone:s"
        ),
    ),
}

STREAMS = list(TABLES)


def columns(table: str) -> list[tuple[str, str]]:
    """The table's columns: Fivetran's, plus partner_id (not on partner)."""
    cols = list(TABLES[table][1])
    if table != "partner" and all(c != "partner_id" for c, _ in cols):
        cols.append(("partner_id", S))
    return cols


def key_properties(table: str) -> list[str]:
    """Fivetran's keys, led by partner_id: each partner's pass loads its own rows (two partners
    can both name one bid list or report template)."""
    keys = TABLES[table][0]
    return keys if table == "partner" or "partner_id" in keys else ["partner_id", *keys]


def json_schema(table: str) -> dict[str, Any]:
    props: dict[str, Any] = {}
    keys = set(key_properties(table))
    for name, kind in columns(table):
        if kind in (D, T):
            prop: dict[str, Any] = {"type": ["string"] if name in keys else ["string", "null"], "format": kind}
        else:
            prop = {"type": [kind] if name in keys else [kind, "null"]}
        props[name] = prop
    return {"type": "object", "properties": props}
