"""TheTradeDesk tap class."""

from __future__ import annotations

from singer_sdk import Tap
from singer_sdk import typing as th  # JSON schema typing helpers

# TODO: Import your custom stream types here:
from tap_thetradedesk import streams


class TapTheTradeDesk(Tap):
    """TheTradeDesk tap class."""

    name = "tap-thetradedesk"

    # TODO: Update this section with the actual config values you expect:
    config_jsonschema = th.PropertiesList(
        th.Property(
            "api_login",
            th.StringType(nullable=False),
            required=True,
            secret=True,
            title="API Login",
            description="The Trade Desk API login email",
        ),
        th.Property(
            "api_password",
            th.StringType(nullable=False),
            required=True,
            secret=True,
            title="API Password",
            description="The Trade Desk API password",
        ),
        th.Property(
            "advertiser_ids",
            th.StringType(nullable=False),
            required=True,
            title="Advertiser IDs",
            description="Comma-separated list of advertiser IDs to replicate",
        ),
        th.Property(
            "report_schedule_ids",
            th.StringType(nullable=True),
            title="Report Schedule IDs",
            description="Optional comma-separated list of report schedule IDs to filter by",
        ),
        th.Property(
            "start_date",
            th.DateTimeType(nullable=True),
            description="The earliest record date to sync",
        ),
        th.Property(
            "api_url",
            th.StringType(nullable=False),
            title="API URL",
            default="https://api.thetradedesk.com/v3",
            description="The Trade Desk API base URL",
        ),
    ).to_dict()

    def discover_streams(self) -> list[streams.TheTradeDeskStream]:
        """Return a list of discovered streams.

        Returns:
            A list of discovered streams.
        """
        # Get base streams
        base_streams = [
            streams.ReportSchedulesStream(self),
            streams.ReportExecutionsStream(self),
        ]

        # Get dynamic report data streams
        report_streams = streams.get_report_data_streams(self)

        # ✅ Force eager schema discovery so dynamic fields are registered in the catalog
        for stream in report_streams:
            _ = stream.get_schema()

        return base_streams + report_streams


if __name__ == "__main__":
    TapTheTradeDesk.cli()
