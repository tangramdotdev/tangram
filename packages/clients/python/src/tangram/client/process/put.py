"""Process storage, translated from client/process/put.ts."""

from typing import TYPE_CHECKING, TypedDict, cast

if TYPE_CHECKING:
    from tangram.client import Client
    from tangram.process import ProcessChildData, ProcessDataObject

from typing import NotRequired

from tangram.error import Error, ErrorData
from tangram.http import Body, Request
from tangram.location import Arg as LocationArg
from tangram.location import ArgObject as LocationArgObject


class Put:
    class Arg(TypedDict):
        children: NotRequired[list["ProcessChildData"] | None]
        data: "ProcessDataObject"
        location: NotRequired[LocationArgObject | None]
        public: NotRequired[bool]

    class Output(TypedDict):
        pass


async def put_process(client: "Client", arg: Put.Arg) -> Put.Output:
    location = arg.get("location")
    body = Body.json(
        {
            **arg,
            "location": None
            if location is None
            else LocationArg.to_data_string(location),
        }
    )
    request = Request(
        "PUT",
        "/processes",
        {"accept": "application/json", "content-type": "application/json"},
        body,
    )
    response = await client.send_with_retry(request)
    if response.status < 200 or response.status >= 300:
        raise Error.from_data(cast(ErrorData, await response.json()))
    return cast(Put.Output, await response.json())
