"""One stream per Fivetran The Trade Desk table, filled from the tap's PartnerReaders."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any, Iterable

from singer_sdk.streams import Stream

from tap_thetradedesk import tables

if TYPE_CHECKING:
    from singer_sdk import Tap


class EntityStream(Stream):
    """A full table read every run: every partner's rows, replaced as a whole downstream."""

    replication_key = None

    def __init__(self, tap: Tap, table: str) -> None:
        self.table = table
        super().__init__(tap, schema=tables.json_schema(table), name=table)
        self.primary_keys = tables.key_properties(table)

    def get_records(self, context: dict | None) -> Iterable[dict[str, Any]]:  # noqa: ARG002
        names = [c for c, _ in tables.columns(self.table)]
        for reader in self._tap.readers():  # type: ignore[attr-defined]
            for row in reader.rows(self.table):
                yield {name: row.get(name) for name in names}
