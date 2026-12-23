"""Artifact checkout arguments and progress, translated from checkout.ts."""

from typing import TYPE_CHECKING, TypedDict, Unpack

if TYPE_CHECKING:
    from tangram.client import Client

from typing import Any, Literal, NotRequired, cast

from ..http import Stream
from ..node import NodeArg, node_to_json
from ..object import Object
from ..progress import Event


class KeywordOptions(TypedDict, total=False):
    dependencies: bool
    extension: str | None
    force: bool
    lock: Literal["auto", "attr", "file"] | None
    path: str | None


class ArgObject(TypedDict):
    nodes: list[NodeArg | str | Object]
    dependencies: NotRequired[bool]
    extension: NotRequired[str | None]
    force: NotRequired[bool]
    lock: NotRequired[Literal["auto", "attr", "file"] | None]
    path: NotRequired[str | None]


class Arg:
    @staticmethod
    def to_json(arg: ArgObject) -> dict[str, Any]:
        output: dict[str, Any] = {
            "nodes": [node_to_json(node) for node in arg["nodes"]]
        }
        if "dependencies" in arg and not arg["dependencies"]:
            output["dependencies"] = arg["dependencies"]
        if arg.get("extension") is not None:
            output["extension"] = arg["extension"]
        if arg.get("force"):
            output["force"] = arg["force"]
        if "lock" in arg:
            if arg["lock"] is None:
                output["lock"] = None
            elif arg["lock"] != "auto":
                output["lock"] = arg["lock"]
        if arg.get("path") is not None:
            output["path"] = arg["path"]
        return output


class Output(TypedDict):
    paths: list[str]


class Checkout:
    Arg = Arg
    Output = Output


async def checkout(
    client: "Client",
    nodes: ArgObject | list[NodeArg | str | Object],
    **options: Unpack[KeywordOptions],
) -> Stream[Event[Output]]:
    arg = (
        {**nodes, **options} if isinstance(nodes, dict) else {"nodes": nodes, **options}
    )
    return await client._progress(
        "/checkout",
        Arg.to_json(cast(ArgObject, arg)),
        lambda value: cast(Output, value),
    )
