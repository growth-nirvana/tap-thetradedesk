"""Report Data stream for tap-thetradedesk."""

import typing as t
import csv
import io
import re
import requests
from datetime import datetime
from singer_sdk import typing as th

from tap_thetradedesk.streams.base import TheTradeDeskStream
from tap_thetradedesk.streams.report_executions import ReportExecutionsStream
from tap_thetradedesk.streams.report_schedules import ReportSchedulesStream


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