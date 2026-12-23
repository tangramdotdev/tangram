"""References to nodes with resolution options."""

from __future__ import annotations

import re
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Self, TypedDict, cast, overload
from urllib.parse import quote, unquote

from .location import Location, LocationObject

_NAMES = ("id", "location", "name", "path", "store", "tag")


class Options(TypedDict, total=False):
    ancestors: list[str]
    id: str | None
    location: LocationObject | None
    name: str | None
    path: str | None
    store: str | None
    tag: str | None


type ReferentOptions = Options


@dataclass
class Referent[T]:
    Options = Options

    node: T
    options: ReferentOptions | None = field(default_factory=Options)

    def to_data_string(self, encode: Callable[[T], str] = str) -> str:
        string = encode_uri_path(str(encode(self.node)))
        params = [
            f"ancestors[{index}]={encode_uri_component(id)}"
            for index, id in enumerate((self.options or {}).get("ancestors", []))
        ]
        for name in _NAMES:
            value = (self.options or {}).get(name)
            if value is not None:
                if name == "location":
                    value = Location.to_data_string(value)
                params.append(f"{name}={encode_uri_component(cast(str, value))}")

        return string + ("?" + "&".join(params) if params else "")

    @classmethod
    @overload
    def from_data_string(cls, data: str) -> Referent[str]: ...

    @classmethod
    @overload
    def from_data_string[U](
        cls, data: str, decode: Callable[[str], U]
    ) -> Referent[U]: ...

    @classmethod
    def from_data_string(
        cls, data: str, decode: Callable[[str], object] | None = None
    ) -> Referent[object]:
        node, separator, query = data.partition("?")
        node = decode_uri_component(node)
        decoded_node = node if decode is None else decode(node)
        options: dict[str, object] = {}
        ancestors: list[str] = []
        for param in query.split("?", 1)[0].split("&") if separator else []:
            name, separator, value = param.partition("=")
            if not separator:
                raise ValueError("missing value")
            value = value.split("=", 1)[0]
            if decode_uri_component(name) == f"ancestors[{len(ancestors)}]":
                ancestors.append(decode_uri_component(value))
                options["ancestors"] = ancestors
            elif name in ("id", "name", "path", "store", "tag"):
                options[name] = decode_uri_component(value)
            elif name == "location":
                options[name] = Location.from_data_string(decode_uri_component(value))
            else:
                raise ValueError("invalid key")
        return Referent(decoded_node, cast(Options, options))

    def without_location(self) -> Self:
        referent = type(self)(
            self.node, None if self.options is None else self.options.copy()
        )
        if referent.options is not None:
            referent.options.pop("ancestors", None)
            referent.options.pop("location", None)
        return referent


def encode_uri_path(value: str) -> str:
    return quote(value, safe="/:@!$&'()*+,;=-._~")


def encode_uri_component(value: str) -> str:
    return quote(value, safe="-._~!*'()")


def decode_uri_component(value: str) -> str:
    if re.search(r"%(?![0-9A-Fa-f]{2})", value):
        raise ValueError("invalid URI component")
    return unquote(value, errors="strict")
