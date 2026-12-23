from typing import NotRequired, TypedDict


class NodeArg(TypedDict):
    ancestors: NotRequired[list[str]]
    node: str
