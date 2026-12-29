"""Process outcomes and wire values."""

from __future__ import annotations

from typing import TYPE_CHECKING, NotRequired, TypedDict

from ..error import Error
from ..value import Value

if TYPE_CHECKING:
    from ..error import ErrorData
    from ..value import ValueData, ValueType


class ProcessOutcome[O: ValueType](TypedDict):
    checksum: str | None
    error: Error | None
    exit: int
    output: NotRequired[O]


class Outcome:
    class Data(TypedDict):
        checksum: NotRequired[str | None]
        error: NotRequired[ErrorData | str | None]
        exit: int
        output: NotRequired[ValueData]

    @staticmethod
    def _apply_ancestors(process: str, error: Error | None, output: ValueType) -> None:
        objects = Value.objects(output)
        if error is not None:
            if error.state.object is None:
                objects.append(error)
            else:
                objects.extend(error._children())
        for obj in objects:
            obj._set_ancestors([process])

    @staticmethod
    def from_data(
        data: Outcome.Data, process: str | int | None = None
    ) -> ProcessOutcome[ValueType]:
        error = data.get("error")
        error = Error.from_data(error) if error is not None else None
        output: ProcessOutcome[ValueType] = {
            "checksum": data.get("checksum"),
            "error": error,
            "exit": data["exit"],
        }
        if "output" in data:
            output["output"] = Value.from_data(data["output"])
        if isinstance(process, str):
            Outcome._apply_ancestors(process, error, output.get("output"))
        return output

    @staticmethod
    def to_data[O: ValueType](value: ProcessOutcome[O]) -> Outcome.Data:
        output: Outcome.Data = {"exit": value["exit"]}
        if value.get("checksum") is not None:
            output["checksum"] = value["checksum"]
        error = value.get("error")
        if error is not None:
            output["error"] = Error.to_data_or_id(error)
        if "output" in value:
            output["output"] = Value.to_data(value["output"])
        return output
