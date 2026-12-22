"""The Trade Desk tap: Fivetran's entity tables (partners, advertisers, campaigns, ad groups,
creatives, bid lists, MyReports schedules) for every partner the sign-in reaches."""

from __future__ import annotations

import json
import sys

from singer_sdk import Tap
from singer_sdk import typing as th

from tap_thetradedesk import tables
from tap_thetradedesk.client import DEFAULT_API_URL, DEFAULT_USER_AGENT, TTDClient
from tap_thetradedesk.fetch import PartnerReader
from tap_thetradedesk.streams import EntityStream

if sys.version_info >= (3, 12):
    from typing import override
else:
    from typing_extensions import override


class TapTheTradeDesk(Tap):
    """The Trade Desk tap class."""

    name = "tap-thetradedesk"

    config_jsonschema = th.PropertiesList(
        th.Property(
            "api_token",
            th.StringType(nullable=True),
            secret=True,
            title="API token",
            description="A Trade Desk API token (TTD-Auth). Or give api_login and api_password.",
        ),
        th.Property("api_login", th.StringType(nullable=True), secret=True, title="API login"),
        th.Property("api_password", th.StringType(nullable=True), secret=True, title="API password"),
        th.Property(
            "partner_ids",
            th.ArrayType(th.StringType),
            description="Partners to read. Default: every partner the sign-in reaches (POST /partner/query).",
        ),
        th.Property("max_workers", th.IntegerType(nullable=True), description="Advertiser reads side by side (default 8)."),
        th.Property("api_url", th.StringType(nullable=True), default=DEFAULT_API_URL),
        th.Property("user_agent", th.StringType(nullable=True), default=DEFAULT_USER_AGENT),
    ).to_dict()

    _client: TTDClient | None = None
    _readers: list[PartnerReader] | None = None

    def client(self) -> TTDClient:
        if self._client is None:
            c = self.config
            self._client = TTDClient(
                api_token=c.get("api_token"),
                login=c.get("api_login"),
                password=c.get("api_password"),
                api_url=c.get("api_url") or DEFAULT_API_URL,
                user_agent=c.get("user_agent") or DEFAULT_USER_AGENT,
                logger=self.logger,
            )
        return self._client

    def readers(self) -> list[PartnerReader]:
        if self._readers is None:
            ids = list(self.config.get("partner_ids") or [])
            if not ids:
                ids = [p["PartnerId"] for p in self.client().query("/partner/query", {}) if p.get("PartnerId")]
                self.logger.info("TTD: the sign-in reaches %s partner(s): %s", len(ids), ", ".join(ids))
            if not ids:
                msg = "The Trade Desk sign-in reaches no partners"
                raise RuntimeError(msg)
            self._readers = [
                PartnerReader(self.client(), pid, max_workers=int(self.config.get("max_workers") or 8), logger=self.logger)
                for pid in ids
            ]
        return self._readers

    @override
    def discover_streams(self) -> list[EntityStream]:
        return [EntityStream(self, table) for table in tables.STREAMS]

    @override
    def sync_all(self) -> None:
        try:
            super().sync_all()
        finally:
            # One line a run can be read from: every call by endpoint and status, retries, and
            # each partner's read times.
            if self._client is not None:
                summary = {
                    **self._client.stats.summary(),
                    "partners": {r.partner_id: r.timings for r in self._readers or []},
                }
                self.logger.info("TTD calls: %s", json.dumps(summary, sort_keys=True))


if __name__ == "__main__":
    TapTheTradeDesk.cli()
