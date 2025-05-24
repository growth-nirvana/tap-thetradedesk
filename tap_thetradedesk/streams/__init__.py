"""Stream type classes for tap-thetradedesk."""

from tap_thetradedesk.streams.base import TheTradeDeskStream
from tap_thetradedesk.streams.report_schedules import ReportSchedulesStream
from tap_thetradedesk.streams.report_executions import ReportExecutionsStream
from tap_thetradedesk.streams.report_data import ReportDataStream, get_report_data_streams

__all__ = [
    "TheTradeDeskStream",
    "ReportSchedulesStream",
    "ReportExecutionsStream",
    "ReportDataStream",
    "get_report_data_streams",
] 