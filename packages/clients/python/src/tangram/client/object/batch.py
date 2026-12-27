"""Object batch insertion, translated from batch.ts."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from tangram.client import Client

from ...location import Arg as LocationArg
from ...location import Location


async def post_object_batch(
    client: Client,
    objects: Mapping[str, Any] | Sequence[Mapping[str, Any]],
    *,
    location=None,
    public: bool = False,
) -> None:
    arg = (
        dict(objects)
        if isinstance(objects, dict)
        else {"objects": objects, "location": location, "public": public}
    )
    location = arg.get("location")
    data = {
        **arg,
        "location": None if location is None else location_to_data_string(location),
    }
    response = await client._request_idempotent("POST", "/objects/batch", data=data)
    await response.close()


def location_to_data_string(location):
    if isinstance(location, str):
        return location
    if "components" in location:
        return LocationArg.to_data_string(location)
    return Location.to_data_string(location)
