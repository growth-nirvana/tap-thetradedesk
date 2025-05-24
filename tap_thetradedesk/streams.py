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

from tap_thetradedesk.streams import (
    TheTradeDeskStream,
    ReportSchedulesStream,
    ReportExecutionsStream,
    ReportDataStream,
    get_report_data_streams,
)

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


class ReportDataStream(TheTradeDeskStream):
    """Base class for report data streams."""

    path = None  # This stream doesn't use a direct API endpoint
    primary_keys: t.ClassVar[list[str]] = ["ReportExecutionId", "RowNumber"]
    replication_key = "LastStateChangeUTC"
    
    # Base schema with required fields
    schema = th.PropertiesList(
        th.Property("ReportExecutionId", th.IntegerType),
        th.Property("ReportScheduleId", th.IntegerType),
        th.Property("ReportScheduleName", th.StringType),
        th.Property("LastStateChangeUTC", th.DateTimeType),
        th.Property("RowNumber", th.IntegerType),
    ).to_dict()

    def __init__(self, tap, report_schedule_id: int, report_schedule_name: str):
        """Initialize the stream.

        Args:
            tap: The tap instance.
            report_schedule_id: The ID of the report schedule.
            report_schedule_name: The name of the report schedule.
        """
        self.report_schedule_id = report_schedule_id
        self.report_schedule_name = report_schedule_name
        self.name = f"report_data_{self.clean_stream_name(report_schedule_name)}"
        super().__init__(tap)
        self._discovered_schema = None
        self._csv_headers = None

    def _discover_csv_headers(self) -> list[str]:
        """Discover the CSV headers for this stream.

        Returns:
            A list of CSV header names.
        """
        if self._csv_headers is None:
            # Get a sample record to determine the schema
            executions_stream = ReportExecutionsStream(self._tap)
            for execution in executions_stream.get_records(None):
                if (execution["ReportExecutionState"] != "Complete" or 
                    execution["ReportScheduleId"] != self.report_schedule_id):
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
                            continue

                        # Read just the header row
                        csv_reader = csv.DictReader(
                            (line.decode('utf-8') for line in response.iter_lines() if line)
                        )
                        if csv_reader.fieldnames:
                            self._csv_headers = csv_reader.fieldnames
                            self.logger.info(f"Discovered CSV headers for stream '{self.name}': {self._csv_headers}")
                            break
                    if self._csv_headers:
                        break
                if self._csv_headers:
                    break

        return self._csv_headers or []

    def get_schema(self) -> dict:
        """Get the schema for this stream.

        Returns:
            The schema for this stream.
        """
        if self._discovered_schema is None:
            # Get CSV headers
            csv_headers = self._discover_csv_headers()
            
            # Create a new schema with all fields
            properties = {}
            
            # Add base fields
            for field, prop in self.schema["properties"].items():
                properties[field] = {
                    "type": ["null", prop["type"]],
                    "description": f"Base field: {field}"
                }
            
            # Add CSV fields
            for field in csv_headers:
                if field not in properties:
                    properties[field] = {
                        "type": ["null", "string"],
                        "description": f"Field from CSV: {field}"
                    }
            
            self._discovered_schema = {
                "type": "object",
                "properties": properties,
                "additionalProperties": False
            }
            
            self.logger.info(f"Discovered schema for stream '{self.name}': {list(properties.keys())}")

        return self._discovered_schema or self.schema

    def get_records(self, context: dict | None) -> t.Iterable[dict]:
        """Get records from the stream.

        Args:
            context: Stream partition or context dictionary.

        Yields:
            One item per (possibly processed) record in the API.
        """
        # Get all report executions for this schedule
        executions_stream = ReportExecutionsStream(self._tap)
        for execution in executions_stream.get_records(context):
            if (execution["ReportExecutionState"] != "Complete" or 
                execution["ReportScheduleId"] != self.report_schedule_id):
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

                    # Yield each row with metadata
                    for row_num, row in enumerate(csv_reader, 1):
                        # Convert date fields to ISO format
                        processed_row = self._process_row(row)
                        
                        record = {
                            "ReportExecutionId": execution["ReportExecutionId"],
                            "ReportScheduleId": execution["ReportScheduleId"],
                            "ReportScheduleName": execution["ReportScheduleName"],
                            "LastStateChangeUTC": execution["LastStateChangeUTC"],
                            "RowNumber": row_num,
                            **processed_row
                        }
                        yield record

    def _process_row(self, row: dict) -> dict:
        """Process a row of data, converting dates and handling special cases.

        Args:
            row: The raw row data from the CSV.

        Returns:
            Processed row data.
        """
        processed = {}
        for key, value in row.items():
            if not value:  # Skip empty values
                continue
                
            # Try to detect and convert dates
            if self._looks_like_date(value):
                try:
                    # Try different date formats
                    for fmt in ['%m/%d/%Y', '%Y-%m-%d', '%d/%m/%Y']:
                        try:
                            date_obj = datetime.strptime(value, fmt)
                            processed[key] = date_obj.isoformat()
                            break
                        except ValueError:
                            continue
                except Exception:
                    processed[key] = value
            else:
                processed[key] = value
                
        return processed

    def _looks_like_date(self, value: str) -> bool:
        """Check if a string value looks like a date.

        Args:
            value: The string value to check.

        Returns:
            True if the value looks like a date, False otherwise.
        """
        # Common date patterns
        date_patterns = [
            r'^\d{1,2}/\d{1,2}/\d{4}$',  # MM/DD/YYYY or DD/MM/YYYY
            r'^\d{4}-\d{2}-\d{2}$',      # YYYY-MM-DD
        ]
        
        return any(re.match(pattern, value) for pattern in date_patterns)

    @staticmethod
    def clean_stream_name(name: str) -> str:
        """Clean the report name to be used as a stream name.

        Args:
            name: The report schedule name.

        Returns:
            A clean stream name.
        """
        # Replace special characters and spaces with underscores
        cleaned = re.sub(r'[^a-zA-Z0-9]', '_', name)
        # Remove multiple underscores
        cleaned = re.sub(r'_+', '_', cleaned)
        # Remove leading/trailing underscores
        cleaned = cleaned.strip('_')
        # Convert to lowercase
        return cleaned.lower()


def get_report_data_streams(tap) -> list[ReportDataStream]:
    """Get a list of report data streams for each report schedule.

    Args:
        tap: The tap instance.

    Returns:
        A list of ReportDataStream instances, one for each report schedule.
    """
    streams = []
    
    # Get all report schedules
    schedules_stream = ReportSchedulesStream(tap)
    for schedule in schedules_stream.get_records(None):
        stream = ReportDataStream(
            tap,
            schedule["ReportScheduleId"],
            schedule["ReportScheduleName"]
        )
        # Force schema discovery during stream creation
        stream.get_schema()
        streams.append(stream)
    
    return streams

__all__ = [
    "TheTradeDeskStream",
    "ReportSchedulesStream",
    "ReportExecutionsStream",
    "ReportDataStream",
    "get_report_data_streams",
]
