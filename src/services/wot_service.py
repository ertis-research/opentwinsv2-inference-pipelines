import logging
from typing import Any, Dict, Optional
from urllib.parse import quote

import httpx

logger = logging.getLogger(__name__)

# Explicit timeouts so a stuck Things service cannot hang the API.
WOT_TIMEOUT = httpx.Timeout(10.0)
# Updating an existing Thing takes about 11 s. Giving up earlier is harmful: the Things service
# still finishes the write later, which can bring back a Thing deleted in the meantime.
WOT_WRITE_TIMEOUT = httpx.Timeout(60.0, connect=10.0)


class WotError(Exception):
    """The Things service failed or answered something unusable (not "thing missing")."""


class WotRejectedError(WotError):
    """The Things service refused the Thing (HTTP 400): the content is wrong, so retrying will not help."""


def _error_summary(error: httpx.HTTPError) -> str:
    """Short cause of a failure. The exception text is not used: it can include the service address."""
    if isinstance(error, httpx.HTTPStatusError):
        return f"HTTP {error.response.status_code}"
    return type(error).__name__


def _thing_path(thing_id: str) -> str:
    # Ids are URNs; keep ':' readable and encode everything else (e.g. '/', '?').
    return f"/things/{quote(thing_id, safe=':')}"


class WotService:
    def __init__(self, url: str):
        self.url = url

    async def get_thing(self, thing_id: str) -> Optional[Dict[str, Any]]:
        """Fetch a Thing Description. Returns None only when the Thing does not exist (404).

        Raises WotError for network failures, other HTTP errors and invalid JSON.
        """
        async with httpx.AsyncClient(timeout=WOT_TIMEOUT) as client:
            try:
                response = await client.get(f"{self.url}{_thing_path(thing_id)}")
            except httpx.HTTPError as e:
                raise WotError(f"Could not fetch Thing {thing_id}: {_error_summary(e)}") from e
            if response.status_code == 404:
                return None
            try:
                response.raise_for_status()
                return response.json()
            except httpx.HTTPError as e:
                raise WotError(f"Could not fetch Thing {thing_id}: {_error_summary(e)}") from e
            except ValueError as e:
                raise WotError(f"Invalid JSON for Thing {thing_id}") from e

    async def save_thing(self, td: Dict[str, Any]) -> None:
        """Create or replace a Thing (PUT is an upsert in the Things service)."""
        thing_id = td["id"]
        async with httpx.AsyncClient(timeout=WOT_WRITE_TIMEOUT) as client:
            try:
                response = await client.put(f"{self.url}{_thing_path(thing_id)}", json=td)
                response.raise_for_status()
            except httpx.HTTPStatusError as e:
                if e.response.status_code == 400:
                    # The body of the answer is not repeated: it can hold addresses
                    raise WotRejectedError(f"The Things service rejected Thing {thing_id}: HTTP 400") from e
                raise WotError(f"Could not save Thing {thing_id}: {_error_summary(e)}") from e
            except httpx.HTTPError as e:
                raise WotError(f"Could not save Thing {thing_id}: {_error_summary(e)}") from e

    async def delete_thing(self, thing_id: str) -> None:
        """Delete a Thing. A missing Thing counts as success.

        The Things service also answers 404 when an internal delete fails, so after a 404
        we check whether the Thing is really gone.
        """
        async with httpx.AsyncClient(timeout=WOT_WRITE_TIMEOUT) as client:
            try:
                response = await client.delete(f"{self.url}{_thing_path(thing_id)}")
            except httpx.HTTPError as e:
                raise WotError(f"Could not delete Thing {thing_id}: {_error_summary(e)}") from e
        if response.is_success:
            return
        if response.status_code == 404:
            if await self.get_thing(thing_id) is None:
                return
            raise WotError(f"Things answered 404 but Thing {thing_id} still exists")
        raise WotError(f"Could not delete Thing {thing_id}: HTTP {response.status_code}")

    async def get_thing_state(self, thing_id: str) -> Optional[Dict[str, Any]]:
        """Fetch the current state of a Thing. Returns None when it cannot be read (the worker then sends missing values)."""
        logger.info("Fetching state of thing %s", thing_id)
        async with httpx.AsyncClient() as client:
            try:
                response = await client.get(f"{self.url}/things/{thing_id}/state")
                response.raise_for_status()
                state_wrapper = response.json()
                return state_wrapper.get("data", state_wrapper)
            except Exception as e:  # any failure means "state unknown"; the cause is logged, not the address
                logger.error("Could not fetch the state of thing %s: %s", thing_id, type(e).__name__)
                return None
