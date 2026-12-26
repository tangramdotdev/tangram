"""Sandbox starts, translated from client/sandbox/start.ts."""

from __future__ import annotations

from typing import TYPE_CHECKING, TypedDict, cast

if TYPE_CHECKING:
    from tangram.client import Client

from tangram.error import Error, ErrorData
from tangram.http import Body, Request, percent_encode
from tangram.location import Arg as LocationArg
from tangram.location import ArgObject as LocationArgObject


class ArgObject(TypedDict, total=False):
    location: LocationArgObject | None
    wait: bool


async def start_sandbox(
    client: Client, id: str, arg: ArgObject | None = None, **options
) -> None:
    started = await try_start_sandbox(client, id, arg, **options)
    if started is None:
        raise ValueError("failed to find the sandbox, or to prove permission to it")


async def try_start_sandbox(
    client: Client, id: str, arg: ArgObject | None = None, **options
) -> bool | None:
    options = cast(ArgObject, {**(arg or {}), **options})
    location = options.get("location")
    body = Body.json(
        {
            "location": None
            if location is None
            else LocationArg.to_data_string(location),
            "wait": options.get("wait", False),
        }
    )
    request = Request(
        "POST",
        f"/sandboxes/{percent_encode(id)}/start",
        {"content-type": "application/json"},
        body,
    )
    response = await client.send_with_retry(request)
    if response.status == 404:
        await response.close()
        return None
    elif response.status == 409:
        await response.close()
        return False
    elif response.status < 200 or response.status >= 300:
        raise Error.from_data(cast(ErrorData, await response.json()))
    await response.close()
    return True
