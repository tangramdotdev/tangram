"""Manage authentication tokens."""

from __future__ import annotations

from typing import TYPE_CHECKING, NotRequired, TypedDict, cast

from tangram.error import Error, ErrorData
from tangram.http import Body, Request, percent_encode
from tangram.location import Arg as LocationArg
from tangram.location import ArgObject, Location, LocationObject

if TYPE_CHECKING:
    from tangram.client import Client


class Data(TypedDict):
    created_at: int
    id: str
    principal: str


class Arg(TypedDict):
    location: NotRequired[ArgObject | None]


class CreateArg(Arg):
    principal: NotRequired[str]


class ListArg(CreateArg):
    cursor: NotRequired[str]
    limit: NotRequired[int]


class CreateOutput(TypedDict):
    data: Data
    token: str


class GetOutput(TypedDict):
    data: Data
    location: NotRequired[LocationObject | None]


class ListOutput(TypedDict):
    cursor: NotRequired[str]
    data: list[GetOutput]


def _location(arg: Arg | None) -> str | None:
    location = arg.get("location") if arg else None
    return LocationArg.to_data_string(location) if location else None


async def create_token(client: Client, arg: CreateArg | None = None) -> CreateOutput:
    body = Body.json({**(arg or {}), "location": _location(arg)})
    request = Request(
        "POST",
        "/tokens",
        {"accept": "application/json", "content-type": "application/json"},
        body,
    )
    response = await client.send_with_retry(request)
    if not 200 <= response.status < 300:
        raise Error.from_data(cast(ErrorData, await response.json()))
    return cast(CreateOutput, await response.json())


def _item(item: GetOutput) -> GetOutput:
    location = item.get("location")
    if isinstance(location, str):
        item["location"] = Location.from_data_string(location)
    return item


async def try_get_token(
    client: Client, id: str, arg: Arg | None = None
) -> GetOutput | None:
    request = Request(
        "GET", f"/tokens/{percent_encode(id)}", {"accept": "application/json"}
    ).arg({"location": _location(arg)})
    response = await client.send_with_retry(request)
    if response.status == 404:
        await response.close()
        return None
    if not 200 <= response.status < 300:
        raise Error.from_data(cast(ErrorData, await response.json()))
    return _item(cast(GetOutput, await response.json()))


async def list_tokens(client: Client, arg: ListArg | None = None) -> ListOutput:
    request = Request("GET", "/tokens", {"accept": "application/json"}).arg(
        {
            "location": _location(arg),
            "expand": True,
            "principal": arg.get("principal") if arg else None,
            "limit": arg.get("limit") if arg else None,
            "cursor": arg.get("cursor") if arg else None,
        }
    )
    response = await client.send_with_retry(request)
    if not 200 <= response.status < 300:
        raise Error.from_data(cast(ErrorData, await response.json()))
    output = cast(ListOutput, await response.json())
    output["data"] = [_item(item) for item in output["data"]]
    return output


async def try_delete_token(client: Client, id: str, arg: Arg | None = None) -> bool:
    request = Request("DELETE", f"/tokens/{percent_encode(id)}").arg(
        {"location": _location(arg)}
    )
    response = await client.send_with_retry(request)
    if response.status != 404 and not 200 <= response.status < 300:
        raise Error.from_data(cast(ErrorData, await response.json()))
    await response.close()
    return response.status != 404
