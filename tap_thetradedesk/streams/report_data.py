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
    primary_keys: t.ClassVar[list[str]] = ["report_execution_id", "row_number"]
    replication_key = "last_state_change_utc"
    
    # Base schema with required fields
    _base_schema = th.PropertiesList(
        th.Property("report_execution_id", th.IntegerType),
        th.Property("report_schedule_id", th.IntegerType),
        th.Property("report_schedule_name", th.StringType),
        th.Property("last_state_change_utc", th.DateTimeType),
        th.Property("row_number", th.IntegerType),
    ).to_dict()

    def __init__(self, tap, report_schedule_id: int, report_schedule_name: str):
        """Initialize the stream.

        Args:
            tap: The tap instance.
            report_schedule_id: The ID of the report schedule.
            report_schedule_name: The name of the report schedule.
        """
        # Initialize instance variables before parent class
        self.report_schedule_id = report_schedule_id
        self.report_schedule_name = report_schedule_name
        self.name = f"report_data_{self.clean_stream_name(report_schedule_name)}"
        self._csv_headers = None
        self._discovered_schema = None
        self._field_name_mapping = {}  # Store original to cleaned field name mapping
        
        # Initialize parent class last
        super().__init__(tap)

    def _discover_csv_headers(self) -> list[str]:
        """Discover the CSV headers for this stream.

        Returns:
            A list of cleaned CSV header names.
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
                            # Create mapping of original to cleaned field names
                            self._field_name_mapping = {
                                field: self.clean_field_name(field)
                                for field in csv_reader.fieldnames
                            }
                            self._csv_headers = list(self._field_name_mapping.values())
                            self.logger.info(f"Discovered CSV headers for stream '{self.name}': {self._csv_headers}")
                            break
                    if self._csv_headers:
                        break
                if self._csv_headers:
                    break

        return self._csv_headers or []

    @property
    def schema(self) -> dict:
        """Get the schema for this stream.

        Returns:
            The schema for this stream.
        """
        if self._discovered_schema is None:
            # Get CSV headers (these are already cleaned)
            csv_headers = self._discover_csv_headers()
            
            # Create a new schema with all fields
            properties = {}
            
            # Add base fields
            for field, prop in self._base_schema["properties"].items():
                # Get the actual type from the property
                prop_type = prop["type"]
                if isinstance(prop_type, list):
                    # If it's already a list, use it
                    type_list = prop_type
                else:
                    # Otherwise, create a list with null and the type
                    type_list = ["null", prop_type]
                
                properties[field] = {
                    "type": type_list,
                    "description": f"Base field: {field}"
                }
            
            # Add CSV fields (using cleaned names)
            for field in csv_headers:
                if field not in properties:
                    properties[field] = {
                        "type": ["null", "string"],
                        "description": f"Field from CSV: {field}"
                    }
            
            # Create the full schema
            self._discovered_schema = {
                "type": "object",
                "properties": properties,
                "$schema": "http://json-schema.org/draft-07/schema#"
            }
            
            self.logger.info(f"Discovered schema for stream '{self.name}': {list(properties.keys())}")

        return self._discovered_schema

    def get_records(self, context: dict | None) -> t.Iterable[dict]:
        """Get records from the stream.

        Args:
            context: Stream partition or context dictionary.

        Yields:
            One item per (possibly processed) record in the API.
        """
        # Get the state for this stream
        state = self.get_context_state(context)
        processed_executions = set(state.get("processed_executions", []))

        # Get all report executions for this schedule
        executions_stream = ReportExecutionsStream(self._tap)
        for execution in executions_stream.get_records(context):
            if (execution["ReportExecutionState"] != "Complete" or 
                execution["ReportScheduleId"] != self.report_schedule_id):
                continue

            # Skip if we've already processed this execution
            execution_id = execution["ReportExecutionId"]
            if execution_id in processed_executions:
                self.logger.info(f"Skipping already processed execution {execution_id} for stream '{self.name}'")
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
                            f"Failed to download report {execution_id}: "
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
                            "report_execution_id": execution_id,
                            "report_schedule_id": execution["ReportScheduleId"],
                            "report_schedule_name": execution["ReportScheduleName"],
                            "last_state_change_utc": execution["LastStateChangeUTC"],
                            "row_number": row_num,
                            **processed_row
                        }
                        yield record

            # Add this execution to the processed set
            processed_executions.add(execution_id)
            state["processed_executions"] = list(processed_executions)
            self.logger.info(f"Added execution {execution_id} to processed executions for stream '{self.name}'")

    def _process_row(self, row: dict) -> dict:
        """Process a row from the CSV file.

        Args:
            row: The row to process.

        Returns:
            The processed row.
        """
        processed = {}
        for key, value in row.items():
            # Get the BigQuery-compliant field name
            clean_key = self._field_name_mapping.get(key, self.clean_field_name(key))
            
            # Convert date fields to ISO format
            if key.lower().endswith("date") and value:
                try:
                    # Try to parse the date and convert to ISO format
                    date = datetime.strptime(value, "%Y-%m-%d")
                    processed[clean_key] = date.isoformat()
                except ValueError:
                    # If parsing fails, keep the original value
                    processed[clean_key] = value
            else:
                processed[clean_key] = value
        return processed

    @staticmethod
    def clean_field_name(name: str) -> str:
        """Clean a field name to be BigQuery-compliant and snake_case.

        Args:
            name: The original field name.

        Returns:
            A BigQuery-compliant field name in snake_case.
        """
        # Replace special characters and spaces with underscores
        cleaned = re.sub(r'[^a-zA-Z0-9]', '_', name)
        
        # Remove multiple underscores
        cleaned = re.sub(r'_+', '_', cleaned)
        
        # Remove leading/trailing underscores
        cleaned = cleaned.strip('_')
        
        # Convert to lowercase
        cleaned = cleaned.lower()
        
        # Ensure it starts with a letter
        if not cleaned or not cleaned[0].isalpha():
            cleaned = 'f_' + cleaned
        
        # Truncate to 300 characters if needed
        if len(cleaned) > 300:
            cleaned = cleaned[:300]
        
        return cleaned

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
        # Remove the forced schema discovery here since it will happen in discover_streams
        streams.append(stream)
    
    return streams 