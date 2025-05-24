"""Base stream class for tap-thetradedesk."""

import typing as t
import requests
from datetime import datetime, timedelta
from singer_sdk import typing as th
from singer_sdk.authenticators import APIAuthenticatorBase
from singer_sdk.streams import RESTStream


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
        self._token = None
        self._token_expiry = None
        self._auth_headers = {}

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
    """The Trade Desk stream class."""

    url_base = "https://api.thetradedesk.com/v3"
    records_jsonpath = "$.Result[*]"
    next_page_token_jsonpath = "$.NextPageToken"

    @property
    def authenticator(self) -> APIAuthenticatorBase:
        """Return a new authenticator object."""
        return TheTradeDeskAuthenticator(
            stream=self,
            api_login=self.config["api_login"],
            api_password=self.config["api_password"],
        )

    def get_url_params(
        self,
        context: dict | None,
        next_page_token: t.Any | None,
    ) -> dict[str, t.Any]:
        """Get URL query parameters.

        Args:
            context: Stream partition or context dictionary.
            next_page_token: Token, page number or any request argument to request the
                next page of data.

        Returns:
            Dictionary of URL query parameters.
        """
        params: dict = {}
        if next_page_token:
            params["page"] = next_page_token
        if self.replication_key:
            params["sort"] = "asc"
            params["order_by"] = self.replication_key
        return params 