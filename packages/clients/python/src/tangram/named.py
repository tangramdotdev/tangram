from dataclasses import dataclass, field
from typing import NotRequired, TypedDict


class Name(TypedDict, total=False):
    custom: str | None
    id: str | None
    path: str | None
    tag: str | None


class NamedData[T](TypedDict):
    name: NotRequired[Name]
    node: T


@dataclass
class Named[T]:
    node: T
    name: Name = field(default_factory=Name)
