"""Process waiting, translated from client/process/wait.ts."""

from typing import TYPE_CHECKING, cast

if TYPE_CHECKING:
    from tangram.client import Client

import json
from collections.abc import Awaitable, Callable
from typing import NotRequired, TypedDict

from tangram.error import Error, ErrorData
from tangram.http import Request, percent_encode
from tangram.location import Arg as LocationArg
from tangram.location import ArgObject as LocationArgObject
from tangram.process.outcome import Outcome, ProcessOutcome
from tangram.value import ValueType


class Wait:
    class Arg(TypedDict):
        lease: NotRequired[str | None]
        location: NotRequired[LocationArgObject | None]


async def wait_process(
    client: "Client", id: str, arg=None, **options
) -> ProcessOutcome[ValueType]:
    promise = await wait_process_promise(client, id, arg, **options)
    outcome = await promise()
    if outcome is None:
        raise ValueError("failed to find the process, or to prove permission to it")
    return outcome


async def wait_process_promise(
    client: "Client", id: str, arg=None, **options
) -> Callable[[], Awaitable[ProcessOutcome[ValueType]]]:
    promise = await try_wait_process_promise(client, id, arg, **options)
    if promise is None:
        raise ValueError("failed to find the process, or to prove permission to it")
    return promise


async def try_wait_process_promise(
    client: "Client", id: str, arg=None, **options
) -> Callable[[], Awaitable[ProcessOutcome[ValueType]]] | None:
    arg = {**(arg or {}), **options}

    async def wait():
        return await wait_process_loop(client, id, arg)

    return wait


async def wait_process_loop(client: "Client", id, arg):
    from tangram.client import backoff

    # Wait again after an end without an outcome, or after an early end with backoff.
    attempt = 0
    while True:
        error, outcome = await wait_process_once(client, id, arg)
        if error is None:
            if outcome is not None:
                return outcome
            continue
        await backoff(client.stream_retry, attempt, error)
        attempt += 1


async def wait_process_once(client: "Client", id, arg):
    request = Request(
        "POST",
        f"/processes/{percent_encode(id)}/wait",
        {"accept": "text/event-stream"},
    ).arg(
        {
            **arg,
            "location": None
            if arg.get("location") is None
            else LocationArg.to_data_string(arg["location"]),
        }
    )
    response = await client.send_idempotent(request)
    if response.status == 404:
        await response.close()
        raise ValueError("failed to find the process, or to prove permission to it")
    elif response.status < 200 or response.status >= 300:
        raise Error.from_data(cast(ErrorData, await response.json()))
    from tangram.client import is_transport_error

    # Read the events, returning the error if the stream is interrupted.
    outcome = None
    events = response.sse().__aiter__()
    while True:
        try:
            event = await events.__anext__()
        except StopAsyncIteration:
            error = ConnectionError(
                "the process wait stream ended before its end event"
            )
            return error, None
        except Exception as error:
            if is_transport_error(error):
                return error, None
            raise
        if event.get("event") == "end":
            return None, outcome
        elif event.get("event") == "outcome":
            outcome = Outcome.from_data(
                json.loads(event["data"]), id if id.startswith("pcs_") else None
            )
        elif event.get("event") == "error":
            data = json.loads(event["data"])
            error = (
                Error.with_id(data) if isinstance(data, str) else Error.from_data(data)
            )
            if is_transport_error(error):
                return error, None
            raise error
        else:
            raise ValueError("invalid process wait event")
