"""Artifact checkin arguments and progress, translated from checkin.ts."""

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from tangram.client import Client

from typing import Any, Literal, NotRequired, TypedDict

from ..http import Stream
from ..http.uri import primitive_string
from ..progress import Event
from ..sandbox import normalize_time_to_live


class Options(TypedDict, total=False):
    checkout_pointers: bool
    destructive: bool
    deterministic: bool
    ignore: bool
    local_dependencies: bool
    lock: Literal["auto", "attr", "file"] | None
    locked: bool
    public: bool
    root: bool
    solve: bool
    time_to_live: float | None
    ttl: float | None
    unsolved_dependencies: bool
    watch: bool


class PathSource(TypedDict):
    kind: Literal["path"]
    path: str


class StoreSource(TypedDict):
    kind: Literal["store"]
    id: str
    path: NotRequired[str]


type Source = PathSource | StoreSource


class Output(TypedDict):
    artifact: str
    source: Source


class ArgObject(TypedDict):
    options: Options
    path: str
    updates: list[str]


class Arg:
    @staticmethod
    def to_json(arg: ArgObject) -> dict[str, Any]:
        source = normalize_time_to_live(arg["options"])
        options = {}
        checkout_pointers = source.get(
            "checkout_pointers", source.get("checkoutPointers")
        )
        if (
            "checkout_pointers" in source or "checkoutPointers" in source
        ) and not checkout_pointers:
            options["checkout_pointers"] = checkout_pointers
        if source.get("destructive"):
            options["destructive"] = source["destructive"]
        if source.get("deterministic"):
            options["deterministic"] = source["deterministic"]
        if "ignore" in source and not source["ignore"]:
            options["ignore"] = source["ignore"]
        if "lock" in source:
            if source["lock"] is None:
                options["lock"] = None
            elif source["lock"] != "auto":
                options["lock"] = source["lock"]
        if source.get("locked"):
            options["locked"] = source["locked"]
        if source.get("public"):
            options["public"] = source["public"]
        if source.get("root"):
            options["root"] = source["root"]
        if "solve" in source and not source["solve"]:
            options["solve"] = source["solve"]
        local_dependencies = source.get(
            "local_dependencies", source.get("localDependencies")
        )
        if (
            "local_dependencies" in source or "localDependencies" in source
        ) and not local_dependencies:
            options["source_dependencies"] = local_dependencies
        if "time_to_live" in source:
            time_to_live = source["time_to_live"]
            options["tag_time_to_live"] = (
                "infinite"
                if time_to_live is None
                else primitive_string(time_to_live) + "s"
            )
        unsolved_dependencies = source.get(
            "unsolved_dependencies", source.get("unsolvedDependencies")
        )
        if unsolved_dependencies:
            options["unsolved_dependencies"] = unsolved_dependencies
        if "watch" in source:
            options["watch"] = source["watch"]
        output = {"options": options, "path": arg["path"]}
        if arg["updates"]:
            output["updates"] = ",".join(arg["updates"])
        return output


class Checkin:
    Arg = Arg
    Output = Output
    Source = Source
    Options = Options


async def checkin(
    client: "Client",
    arg: ArgObject | str,
    *,
    options: Options | None = None,
    updates: list[str] | None = None,
) -> Stream[Event[Output]]:
    if isinstance(arg, str):
        arg = {"options": options or {}, "path": arg, "updates": updates or []}
    return await client._progress("/checkin", Arg.to_json(arg))
