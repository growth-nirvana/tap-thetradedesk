"""REST client handling, including TheTradeDeskStream base class."""

from __future__ import annotations

import decimal
import typing as t
from importlib import resources
import json
import logging
from datetime import datetime, timedelta
from typing import Any, Dict, Optional

from singer_sdk.authenticators import BearerTokenAuthenticator, APIAuthenticatorBase
from singer_sdk.helpers.jsonpath import extract_jsonpath
from singer_sdk.pagination import BaseAPIPaginator  # noqa: TC002
from singer_sdk.streams import RESTStream
import requests

if t.TYPE_CHECKING:
    from singer_sdk.helpers.types import Context


# TODO: Delete this is if not using json files for schema definition
SCHEMAS_DIR = resources.files(__package__) / "schemas"

_AuthToken = Optional[str]


class TheTradeDeskAuthenticator(APIAuthenticatorBase):
    """Authenticator class for The Trade Desk."""

    def __init__(
        self,
        stream: RESTStream,
        api_login: str,
        api_password: str,
    ) -> None:
        """Create a new authenticator.

        Args:
            stream: The stream instance to use with this authenticator.
            api_login: The Trade Desk API login email.
            api_password: The Trade Desk API password.
        """
        self.stream = stream
        self._api_login = api_login
        self._api_password = api_password
        self._token: _AuthToken = None
        self._token_expiry: Optional[datetime] = None
        self._auth_headers: dict[str, str] = {}

    @property
    def auth_params(self) -> dict[str, str]:
        """Return a dictionary of auth parameters to be applied to the URL.

        Returns:
            An empty dictionary since we use header-based authentication.
        """
        return {}

    @property
    def auth_headers(self) -> dict[str, str]:
        """Return a dictionary of auth headers to be applied.

        Returns:
            A dictionary of auth headers.
        """
        if not self._token or (
            self._token_expiry and datetime.utcnow() >= self._token_expiry
        ):
            self._token = self._get_new_token()
            # Set token expiry to 1 hour from now (TTD tokens typically last 1 hour)
            self._token_expiry = datetime.utcnow() + timedelta(hours=1)
            self._auth_headers = {
                "Content-Type": "application/json",
                "TTD-Auth": self._token,
            }

        return self._auth_headers

    @auth_headers.setter
    def auth_headers(self, value: dict[str, str]) -> None:
        """Set the auth headers.

        Args:
            value: The new auth headers dictionary.
        """
        self._auth_headers = value

    def _get_new_token(self) -> str:
        """Get a new token from The Trade Desk API.

        Returns:
            A new token string.

        Raises:
            RuntimeError: If the token request fails.
        """
        auth_url = f"{self.stream.config['api_url']}/authentication"
        payload = {
            "Login": self._api_login,
            "Password": self._api_password,
        }
        response = requests.post(auth_url, json=payload)
        if response.status_code != 200:
            raise RuntimeError(
                f"Failed to get token: {response.status_code} {response.text}"
            )
        data = response.json()
        return data.get("Token")


class TheTradeDeskStream(RESTStream):
    """TheTradeDesk stream class."""

    # Update this value if necessary or override `parse_response`.
    records_jsonpath = "$[*]"

    # Update this value if necessary or override `get_new_paginator`.
    next_page_token_jsonpath = "$.next_page"  # noqa: S105

    @property
    def url_base(self) -> str:
        """Return the API URL root, configurable via tap settings."""
        return self.config["api_url"]

    @property
    def authenticator(self) -> APIAuthenticatorBase:
        """Return a new authenticator object."""
        return TheTradeDeskAuthenticator(
            stream=self,
            api_login=self.config["api_login"],
            api_password=self.config["api_password"],
        )

    @property
    def http_headers(self) -> dict:
        """Return the http headers needed.

        Returns:
            A dictionary of HTTP headers.
        """
        # If not using an authenticator, you may also provide inline auth headers:
        # headers["Private-Token"] = self.config.get("auth_token")  # noqa: ERA001
        return {}

    def get_new_paginator(self) -> BaseAPIPaginator:
        """Create a new pagination helper instance.

        If the source API can make use of the `next_page_token_jsonpath`
        attribute, or it contains a `X-Next-Page` header in the response
        then you can remove this method.

        If you need custom pagination that uses page numbers, "next" links, or
        other approaches, please read the guide: https://sdk.meltano.com/en/v0.25.0/guides/pagination-classes.html.

        Returns:
            A pagination helper instance.
        """
        return super().get_new_paginator()

    def get_next_page_token(
        self,
        response: requests.Response,
        previous_token: Optional[Any],
    ) -> Optional[Any]:
        """Return a token for identifying next page or None if no more pages.

        Args:
            response: The response from the API.
            previous_token: The previous page token.

        Returns:
            The next page token or None if no more pages.
        """
        # This is implemented in the specific stream classes
        return None

    def get_url_params(
        self,
        context: Optional[dict],
        next_page_token: Optional[Any],
    ) -> Dict[str, Any]:
        """Return a dictionary of values to be used in URL parameterization.

        Args:
            context: The stream context.
            next_page_token: The next page index or offset.

        Returns:
            A dictionary of URL query parameters.
        """
        # This is implemented in the specific stream classes
        return {}

    def prepare_request_payload(
        self,
        context: Context | None,  # noqa: ARG002
        next_page_token: t.Any | None,  # noqa: ARG002, ANN401
    ) -> dict | None:
        """Prepare the data payload for the REST API request.

        By default, no payload will be sent (return None).

        Args:
            context: The stream context.
            next_page_token: The next page index or value.

        Returns:
            A dictionary with the JSON body for a POST requests.
        """
        # TODO: Delete this method if no payload is required. (Most REST APIs.)
        return None

    def parse_response(self, response: requests.Response) -> t.Iterable[dict]:
        """Parse the response and return an iterator of result records.

        Args:
            response: The HTTP response object.

        Returns:
            An iterator of result records.
        """
        data = response.json()
        results = data.get("Result", [])
        for result in results:
            yield result

    def post_process(
        self,
        row: dict,
        context: Context | None = None,  # noqa: ARG002
    ) -> dict | None:
        """As needed, append or transform raw data to match expected structure.

        Args:
            row: An individual record from the stream.
            context: The stream context.

        Returns:
            The updated record dictionary, or ``None`` to skip the record.
        """
        # TODO: Delete this method if not needed.
        return row
