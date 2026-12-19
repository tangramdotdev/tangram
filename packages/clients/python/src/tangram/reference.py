"""References with resolution options."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass, field
from typing import ClassVar, NotRequired, TypedDict, cast, overload

from .location import Arg, ArgObject
from .referent import decode_uri_component, encode_uri_component


class Options(TypedDict, total=False):
    get: str | None
    id: str | None
    location: ArgObject | None
    name: str | None
    path: str | None
    source: str | None
    store: str | None
    tag: str | None


class DataOptions(TypedDict, total=False):
    get: str | None
    id: str | None
    location: str | None
    name: str | None
    path: str | None
    source: str | None
    store: str | None
    tag: str | None


class ReferenceData[T](TypedDict):
    node: T
    options: NotRequired[DataOptions | None]


type ReferenceOptions = Options


@dataclass
class Reference[T]:
    String: ClassVar[type[str]] = str
    Object: ClassVar[type[Reference]]
    Options = Options
    Data: ClassVar[type[Data]]

    node: T
    options: ReferenceOptions | None = field(default_factory=Options)

    @overload
    def to_data(self) -> ReferenceData[T]: ...

    @overload
    def to_data[U](self, encode: Callable[[T], U]) -> ReferenceData[U]: ...

    def to_data(
        self, encode: Callable[[T], object] | None = None
    ) -> ReferenceData[object]:
        node = self.node if encode is None else encode(self.node)
        options = {
            key: (self.options or {})[key]
            for key in (
                "get",
                "id",
                "location",
                "name",
                "path",
                "source",
                "store",
                "tag",
            )
            if (self.options or {}).get(key) is not None
        }
        if "location" in options:
            options["location"] = Arg.to_data_string(
                cast(ArgObject, options["location"])
            )
        return {"node": node, "options": cast(DataOptions, options)}

    @classmethod
    @overload
    def from_data[U](cls, data: ReferenceData[U]) -> Reference[U]: ...

    @classmethod
    @overload
    def from_data[U, V](
        cls, data: ReferenceData[U], decode: Callable[[U], V]
    ) -> Reference[V]: ...

    @classmethod
    def from_data(
        cls,
        data: ReferenceData[object],
        decode: Callable[[object], object] | None = None,
    ) -> Reference[object]:
        assert isinstance(data, dict)
        node = data["node"] if decode is None else decode(data["node"])
        raw = dict(data.get("options") or {})
        options = {
            key: raw[key]
            for key in (
                "get",
                "id",
                "location",
                "name",
                "path",
                "source",
                "store",
                "tag",
            )
            if (data.get("options") or {}).get(key) is not None
        }
        if "location" in options:
            options["location"] = Arg.from_data_string(cast(str, options["location"]))
        return Reference(node, cast(Options, options))

    def to_data_string(self, encode: Callable[[T], str] = str) -> str:
        node = encode(self.node)
        string = str(node)
        params = []
        for name in (
            "get",
            "id",
            "location",
            "name",
            "path",
            "source",
            "store",
            "tag",
        ):
            value = (self.options or {}).get(name)
            if value is None:
                continue
            if name == "location":
                value = Arg.to_data_string(value)
            params.append(f"{name}={encode_uri_component(cast(str, value))}")

        return string + ("?" + "&".join(params) if params else "")

    @classmethod
    @overload
    def from_data_string(cls, data: str) -> Reference[str]: ...

    @classmethod
    @overload
    def from_data_string[U](
        cls, data: str, decode: Callable[[str], U]
    ) -> Reference[U]: ...

    @classmethod
    def from_data_string(
        cls, data: str, decode: Callable[[str], object] | None = None
    ) -> Reference[object]:
        node, separator, query = data.partition("?")
        decoded_node = node if decode is None else decode(node)
        options: dict[str, object] = {}
        for param in query.split("?", 1)[0].split("&") if separator else []:
            key, separator, value = param.partition("=")
            if not separator:
                raise ValueError("missing value")
            value = value.split("=", 1)[0]
            if key in ("get", "id", "name", "path", "source", "store", "tag"):
                options[key] = decode_uri_component(value)
            elif key == "location":
                options[key] = Arg.from_data_string(decode_uri_component(value))
            else:
                raise ValueError("invalid key")
        return Reference(decoded_node, cast(Options, options))


class Data:
    Options = DataOptions


Reference.Object = Reference
Reference.Data = Data
