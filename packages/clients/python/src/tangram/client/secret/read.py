"""Secret reads, translated from client/secret/read.ts."""

from __future__ import annotations

from typing import TYPE_CHECKING, cast

if TYPE_CHECKING:
    from tangram.client import Client
    from tangram.secret import ReadArg, ReadOutput

from tangram.error import Error, ErrorData
from tangram.http import Body, Request, percent_encode


async def read_secret(
    client: Client, selector: str, arg: ReadArg | None = None
) -> ReadOutput:
    output = await try_read_secret(client, selector, arg)
    if output is None:
        raise ValueError(
            f"the secret {selector} does not exist or the principal may not read it"
        )
    return output


async def try_read_secret(
    client: Client, selector: str, arg: ReadArg | None = None
) -> ReadOutput | None:
    checksum = None if arg is None else arg.get("checksum")
    body = Body.json({} if checksum is None else {"checksum": checksum})
    path = ":".join(percent_encode(component) for component in selector.split("/"))
    request = Request(
        "POST",
        f"/secrets/{path}/read",
        {"accept": "application/json", "content-type": "application/json"},
        body,
    )
    response = await client.send_with_retry(request)
    if response.status == 404:
        await response.close()
        return None
    elif response.status < 200 or response.status >= 300:
        raise Error.from_data(cast(ErrorData, await response.json()))
    output = cast("ReadOutput", await response.json())
    return output
