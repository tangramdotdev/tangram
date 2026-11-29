"""References to secrets, which are not the secrets' values."""

from __future__ import annotations

from typing import TYPE_CHECKING, ClassVar, NotRequired, Self, TypedDict, cast

from .assert_ import assert_

if TYPE_CHECKING:
    from .client import Client


def secret(selector: str, checksum: str | None = None) -> Secret:
    """Create a reference to a secret, with an optional checksum of its value."""
    return Secret(selector, checksum)


class Secret:
    Data: ClassVar[type[Data]]
    __tangram_atomic__ = None

    def __init__(self, selector: str, checksum: str | None = None) -> None:
        self._checksum = checksum
        self._selector = selector

    @classmethod
    def expect(cls, value: object) -> Self:
        assert_(isinstance(value, cls))
        return cast(Self, value)

    @classmethod
    def assert_(cls, value: object) -> None:
        assert_(isinstance(value, cls))

    def to_data(self) -> Data:
        data: Data = {"selector": self.selector}
        if self.checksum is not None:
            data["checksum"] = self.checksum
        return data

    @classmethod
    def from_data(cls, data: Data) -> Self:
        return cls(data["selector"], data.get("checksum"))

    @property
    def checksum(self) -> str | None:
        """Get this secret's checksum."""
        return self._checksum

    @property
    def selector(self) -> str:
        """Get this secret's selector, which is its specifier or its ID."""
        return self._selector

    async def read(self, client: Client | None = None) -> str:
        """Read this secret's value as the process's owner."""
        if client is None:
            from .client import client
        arg: ReadArg = {}
        if self._checksum is not None:
            arg["checksum"] = self._checksum
        output = await client.read_secret(self._selector, arg)
        return output["value"]


class Data(TypedDict):
    checksum: NotRequired[str]
    selector: str


class ReadArg(TypedDict, total=False):
    checksum: str


class ReadOutput(TypedDict):
    value: str


Secret.Data = Data
