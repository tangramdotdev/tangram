"""References with resolution options."""

from __future__ import annotations

import re
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import ClassVar, TypedDict, cast, overload

from .location import Arg, ArgObject
from .referent import decode_uri_component, encode_uri_component, encode_uri_path


class Options(TypedDict, total=False):
    ancestors: list[str]
    get: str | None
    id: str | None
    location: ArgObject | None
    name: str | None
    path: str | None
    source: str | None
    store: str | None
    tag: str | None


type ReferenceOptions = Options


@dataclass
class Reference[T]:
    String: ClassVar[type[str]] = str
    Object: ClassVar[type[Reference]]
    Options = Options

    node: T
    options: ReferenceOptions | None = field(default_factory=Options)

    @staticmethod
    def without_ancestors(reference: str) -> str:
        prefix, separator, fragment = reference.partition("#")
        node, _, query = prefix.partition("?")
        if "ancestors" not in query:
            return reference
        params = [
            param
            for param in query.split("&")
            if not re.match(r"^ancestors(?:\[|%5B)\d+(?:\]|%5D)=", param, re.I)
        ]
        return node + ("?" + "&".join(params) if params else "") + separator + fragment

    def to_data_string(self, encode: Callable[[T], str] = str) -> str:
        node = encode(self.node)
        string = encode_uri_path(str(node))
        params = [
            f"ancestors[{index}]={encode_uri_component(id)}"
            for index, id in enumerate((self.options or {}).get("ancestors", []))
        ]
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
        node = decode_uri_component(node)
        decoded_node = node if decode is None else decode(node)
        options: dict[str, object] = {}
        ancestors: list[str] = []
        for param in query.split("?", 1)[0].split("&") if separator else []:
            key, separator, value = param.partition("=")
            if not separator:
                raise ValueError("missing value")
            value = value.split("=", 1)[0]
            if decode_uri_component(key) == f"ancestors[{len(ancestors)}]":
                ancestors.append(decode_uri_component(value))
                options["ancestors"] = ancestors
            elif key in ("get", "id", "name", "path", "source", "store", "tag"):
                options[key] = decode_uri_component(value)
            elif key == "location":
                options[key] = Arg.from_data_string(decode_uri_component(value))
            else:
                raise ValueError("invalid key")
        return Reference(decoded_node, cast(Options, options))


Reference.Object = Reference
