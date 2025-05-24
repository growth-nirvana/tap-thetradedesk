"""Stream type classes for tap-thetradedesk."""

from __future__ import annotations

import typing as t
from importlib import resources
from datetime import datetime
import json
import csv
import io
import requests
import inflection
import re

from singer_sdk import typing as th  # JSON Schema typing helpers

from tap_thetradedesk.client import TheTradeDeskStream

# TODO: Delete this is if not using json files for schema definition
SCHEMAS_DIR = resources.files(__package__) / "schemas"
# TODO: - Override `UsersStream` and `GroupsStream` with your own stream definition.
#       - Copy-paste as many times as needed to create multiple stream types.


class UsersStream(TheTradeDeskStream):
    """Define custom stream."""

    name = "users"
    path = "/users"
    primary_keys: t.ClassVar[list[str]] = ["id"]
    replication_key = None
    # Optionally, you may also use `schema_filepath` in place of `schema`:
    # schema_filepath = SCHEMAS_DIR / "users.json"  # noqa: ERA001
    schema = th.PropertiesList(
        th.Property("name", th.StringType),
        th.Property(
            "id",
            th.StringType,
            description="The user's system ID",
        ),
        th.Property(
            "age",
            th.IntegerType,
            description="The user's age in years",
        ),
        th.Property(
            "email",
            th.StringType,
            description="The user's email address",
        ),
        th.Property("street", th.StringType),
        th.Property("city", th.StringType),
        th.Property(
            "state",
            th.StringType,
            description="State name in ISO 3166-2 format",
        ),
        th.Property("zip", th.StringType),
    ).to_dict()


class GroupsStream(TheTradeDeskStream):
    """Define custom stream."""

    name = "groups"
    path = "/groups"
    primary_keys: t.ClassVar[list[str]] = ["id"]
    replication_key = "modified"
    schema = th.PropertiesList(
        th.Property("name", th.StringType),
        th.Property("id", th.StringType),
        th.Property("modified", th.DateTimeType),
    ).to_dict()


class ReportSchedulesStream(TheTradeDeskStream):
    """Report Schedules stream."""

    name = "report_schedules"
    path = "/myreports/reportschedule/query"
    primary_keys: t.ClassVar[list[str]] = ["ReportScheduleId"]
    replication_key = None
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

    def get_url_params(
        self,
        context: dict | None,
        next_page_token: t.Any | None,
    ) -> dict[str, t.Any]:
        """Get URL query parameters."""
        params = {
            "PageSize": 100,
            "PageStartIndex": next_page_token or 0,
        }
        return params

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


class ReportDataStream(TheTradeDeskStream):
    """Report Data stream that downloads and parses CSV reports."""

    name = "report_data"
    path = None  # This stream doesn't use a direct API endpoint
    primary_keys: t.ClassVar[list[str]] = ["ReportExecutionId", "RowNumber"]
    replication_key = "LastStateChangeUTC"
    
    # Schema will be dynamically generated based on the CSV headers
    schema = th.PropertiesList(
        th.Property("ReportExecutionId", th.IntegerType),
        th.Property("ReportScheduleId", th.IntegerType),
        th.Property("ReportScheduleName", th.StringType),
        th.Property("LastStateChangeUTC", th.DateTimeType),
        th.Property("RowNumber", th.IntegerType),
        # Additional fields will be added dynamically based on CSV headers
    ).to_dict()

    def clean_report_name(self, name: str) -> str:
        """Clean the report name by removing special characters and normalizing spaces."""
        # Replace special characters with spaces
        cleaned = re.sub(r'[|]', ' ', name)
        # Remove all spaces
        cleaned = re.sub(r'\s+', '', cleaned)
        return cleaned.strip()

    def get_records(self, context: dict | None) -> t.Iterable[dict]:
        """Get records from the stream.

        Args:
            context: Stream partition or context dictionary.

        Yields:
            One item per (possibly processed) record in the API.
        """
        # Get all report executions
        executions_stream = ReportExecutionsStream(self._tap)
        for execution in executions_stream.get_records(context):
            if execution["ReportExecutionState"] != "Complete":
                continue

            # Get the download URL
            for delivery in execution.get("ReportDeliveries", []):
                download_url = delivery.get("DownloadURL")
                if not download_url:
                    continue

                # Download the report using streaming
                with requests.get(
                    download_url,
                    headers=self.authenticator.auth_headers,
                    stream=True
                ) as response:
                    if response.status_code != 200:
                        self.logger.warning(
                            f"Failed to download report {execution['ReportExecutionId']}: "
                            f"{response.status_code} {response.text}"
                        )
                        continue

                    # Process CSV in chunks
                    csv_reader = csv.DictReader(
                        (line.decode('utf-8') for line in response.iter_lines() if line)
                    )
                    
                    # Update schema if needed
                    if not hasattr(self, '_schema_updated'):
                        self._update_schema(csv_reader.fieldnames)
                        self._schema_updated = True

                    # Yield each row with metadata
                    for row_num, row in enumerate(csv_reader, 1):
                        record = {
                            "ReportExecutionId": execution["ReportExecutionId"],
                            "ReportScheduleId": execution["ReportScheduleId"],
                            "ReportScheduleName": execution["ReportScheduleName"],
                            "LastStateChangeUTC": execution["LastStateChangeUTC"],
                            "RowNumber": row_num,
                            **row
                        }
                        yield record

    def _update_schema(self, fieldnames: list[str]) -> None:
        """Update the schema based on CSV headers.

        Args:
            fieldnames: List of field names from the CSV header.
        """
        properties = self.schema["properties"].copy()
        
        # Add each CSV column to the schema
        for field in fieldnames:
            if field not in properties:
                # Default to string type for all fields
                properties[field] = th.Property(field, th.StringType).to_dict()
        
        self.schema["properties"] = properties
