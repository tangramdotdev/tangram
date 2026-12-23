from typing import NotRequired, TypedDict

from .object import Object


class NodeArg(TypedDict):
    ancestors: NotRequired[list[str]]
    node: str


def node_to_json(node: NodeArg | str | Object) -> NodeArg | str:
    if isinstance(node, Object):
        ancestors = node._ancestors()
        if ancestors:
            return {"ancestors": ancestors, "node": node.id}
        return node.id
    return node
