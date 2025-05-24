"""Report Executions stream for tap-thetradedesk."""

import typing as t
import requests
from datetime import datetime
from singer_sdk import typing as th

from tap_thetradedesk.streams.base import TheTradeDeskStream


class ReportExecutionsStream(TheTradeDeskStream):
    """Report Executions stream."""

    name = "report_executions"
    path = "/myreports/reportexecution/query/advertisers"
    primary_keys: t.ClassVar[list[str]] = ["ReportExecutionId"]
    replication_key = "LastStateChangeUTC"
    http_method = "POST"  # Specify POST as the HTTP method
    schema = th.PropertiesList(
        th.Property("ReportExecutionId", th.IntegerType),
        th.Property("ReportExecutionState", th.StringType),
        th.Property("LastStateChangeUTC", th.DateTimeType),
        th.Property("DisabledReason", th.StringType, required=False),
        th.Property("Timezone", th.StringType),
        th.Property("ReportStartDateInclusive", th.StringType),
        th.Property("ReportEndDateExclusive", th.StringType),
        th.Property("ReportScheduleId", th.IntegerType),
        th.Property("ReportScheduleName", th.StringType),
        th.Property("ReportDeliveries", th.ArrayType(
            th.ObjectType(
                th.Property("ReportDestination", th.StringType),
                th.Property("DeliveredPath", th.StringType),
                th.Property("DeliveredUTC", th.StringType),
                th.Property("DownloadURL", th.StringType),
                th.Property("DownloadURLExpirationUTC", th.StringType),
            )
        )),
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
        # Get the last synced timestamp from state
        last_synced = self.get_starting_timestamp(context)
        
        # Split comma-separated advertiser IDs
        advertiser_ids = [aid.strip() for aid in self.config["advertiser_ids"].split(",") if aid.strip()]
        
        payload = {
            "AdvertiserIds": advertiser_ids,
            "PageSize": 100,
            "PageStartIndex": next_page_token or 0,
            "SortFields": [
                {
                    "FieldId": "LastStatusChangeUTC",
                    "Ascending": False
                }
            ]
        }
        
        # Add date filtering if we have a last synced timestamp
        if last_synced:
            payload["ExecutionSpansStartDate"] = last_synced.isoformat()
        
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

    def post_process(
        self,
        row: dict,
        context: dict | None = None,
    ) -> dict | None:
        """Post-process a record."""
        # Convert string dates to datetime objects for LastStateChangeUTC and deliveries
        if "LastStateChangeUTC" in row:
            row["LastStateChangeUTC"] = datetime.fromisoformat(row["LastStateChangeUTC"].replace("Z", "+00:00"))
        
        # Process deliveries
        if "ReportDeliveries" in row:
            for delivery in row["ReportDeliveries"]:
                if "DownloadURLExpirationUTC" in delivery and delivery["DownloadURLExpirationUTC"]:
                    delivery["DownloadURLExpirationUTC"] = datetime.fromisoformat(
                        delivery["DownloadURLExpirationUTC"].replace("Z", "+00:00")
                    )
                if "DeliveredUTC" in delivery and delivery["DeliveredUTC"]:
                    delivery["DeliveredUTC"] = datetime.fromisoformat(
                        delivery["DeliveredUTC"].replace("Z", "+00:00")
                    )
        
        return row 