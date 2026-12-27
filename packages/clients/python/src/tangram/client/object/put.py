"""Insert an object."""

from __future__ import annotations

from collections.abc import Mapping
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from tangram.client import Client

from ...http import percent_encode
from ...location import Arg as LocationArg
from ...location import Location


async def put_object(
    client: Client,
    id: str,
    data: Mapping[str, Any],
    *,
    location=None,
    public: bool = False,
) -> None:
    if "data" in data:
        arg = data
        data = arg["data"]
        location = arg.get("location")
        public = arg.get("public", public)
    response = await client._request_idempotent(
        "PUT",
        f"/objects/{percent_encode(id)}",
        data=data,
        arg={
            "location": None if location is None else location_to_data_string(location),
            "public": public,
        },
    )
    await response.close()


def location_to_data_string(location):
    if isinstance(location, str):
        return location
    if "components" in location:
        return LocationArg.to_data_string(location)
    return Location.to_data_string(location)
