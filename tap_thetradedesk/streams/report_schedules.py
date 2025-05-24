"""Report Schedules stream for tap-thetradedesk."""

import typing as t
import requests
from singer_sdk import typing as th

from tap_thetradedesk.streams.base import TheTradeDeskStream


class ReportSchedulesStream(TheTradeDeskStream):
    """Report Schedules stream."""

    name = "report_schedules"
    path = "/myreports/reportschedule/query"
    primary_keys: t.ClassVar[list[str]] = ["ReportScheduleId"]
    replication_key = None
    http_method = "POST"  # Specify POST as the HTTP method
    schema = th.PropertiesList(
        th.Property("ReportScheduleId", th.IntegerType),
        th.Property("ReportScheduleName", th.StringType),
        th.Property("ReportStartDateInclusive", th.StringType),
        th.Property("ReportEndDateExclusive", th.StringType),
        th.Property("ReportScheduleStatus", th.StringType),
        th.Property("ReportFileFormat", th.StringType),
        th.Property("ReportScheduleType", th.StringType),
        th.Property("ReportScheduleFrequency", th.StringType),
        th.Property("ReportScheduleTimeZone", th.StringType),
        th.Property("ReportScheduleTime", th.StringType),
        th.Property("ReportScheduleDays", th.ArrayType(th.StringType)),
        th.Property("ReportScheduleMonths", th.ArrayType(th.StringType)),
        th.Property("ReportScheduleDayOfMonth", th.IntegerType),
        th.Property("ReportScheduleDayOfWeek", th.IntegerType),
        th.Property("ReportScheduleHour", th.IntegerType),
        th.Property("ReportScheduleMinute", th.IntegerType),
    ).to_dict()

    def prepare_request_payload(
        self,
        context: dict | None,
        next_page_token: t.Any | None,
    ) -> dict[str, t.Any]:
        """Prepare the data payload for the REST API request.

        Args:
            context: The stream context.
            next_page_token: The next page index or value.

        Returns:
            A dictionary with the JSON body for a POST requests.
        """
        # Split comma-separated advertiser IDs
        advertiser_ids = [aid.strip() for aid in self.config["advertiser_ids"].split(",") if aid.strip()]
        
        payload = {
            "AdvertiserIds": advertiser_ids,
            "PageSize": 100,
            "PageStartIndex": next_page_token or 0,
        }
        
        # Split comma-separated report schedule IDs if present
        if self.config.get("report_schedule_ids"):
            report_schedule_ids = [sid.strip() for sid in self.config["report_schedule_ids"].split(",") if sid.strip()]
            if report_schedule_ids:
                payload["ReportScheduleIds"] = report_schedule_ids
                
        return payload

    def get_next_page_token(
        self,
        response: requests.Response,
        previous_token: t.Any | None,
    ) -> t.Any | None:
        """Get next page token."""
        data = response.json()
        results = data.get("Result", [])
        result_count = data.get("ResultCount", len(results))
        total_filtered_count = data.get("TotalFilteredCount", None)
        
        if not results or (total_filtered_count is not None and len(results) >= total_filtered_count):
            return None
            
        return (previous_token or 0) + result_count 