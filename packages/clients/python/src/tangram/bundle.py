"""Bundle an artifact with its dependencies."""

import asyncio
from typing import TYPE_CHECKING

from . import path
from .artifact import Artifact
from .client import client as default_client
from .directory import Directory
from .file import File
from .resolve import Unresolved, resolve
from .symlink import Symlink

if TYPE_CHECKING:
    from .client import Client

type ArtifactValue = Directory | File | Symlink


async def bundle(
    artifact: Unresolved[ArtifactValue], *, client: "Client | None" = None
) -> ArtifactValue:
    artifact = await resolve(artifact)
    assert Artifact.is_(artifact)
    client = client or default_client
    await artifact.store(client)
    dependencies = {}
    await _collect_dependencies(artifact, dependencies, client)
    if not dependencies:
        return artifact
    assert isinstance(artifact, Directory)
    entries = {}
    for id, dependency in sorted(dependencies.items()):
        entries[id] = await _remove_dependencies(dependency, 3, client)
    store = await Directory.new(entries, client=client)
    value = await _remove_dependencies(artifact, 0, client)
    assert isinstance(value, Directory)
    return await Directory.new(value, {".tangram": {"store": store}}, client=client)


async def _collect_dependencies(
    artifact: ArtifactValue, dependencies: dict[str, ArtifactValue], client: "Client"
) -> None:
    if isinstance(artifact, Directory):
        for child in (await artifact.entries(client)).values():
            await _collect_dependencies(child, dependencies, client)
    elif isinstance(artifact, File):
        for dependency in await artifact.dependency_objects(client):
            if not Artifact.is_(dependency) or dependency.id in dependencies:
                continue
            dependencies[dependency.id] = dependency
            await _collect_dependencies(dependency, dependencies, client)
    else:
        dependency = await artifact.artifact(client)
        if dependency is not None and dependency.id not in dependencies:
            dependencies[dependency.id] = dependency
            await _collect_dependencies(dependency, dependencies, client)


async def _remove_dependencies(
    artifact: ArtifactValue, depth: int, client: "Client"
) -> ArtifactValue:
    if isinstance(artifact, Directory):
        entries = await artifact.entries(client)
        children = await asyncio.gather(
            *(
                _remove_dependencies(child, depth + 1, client)
                for child in entries.values()
            )
        )
        return await Directory.new(
            dict(zip(entries, children, strict=True)), client=client
        )
    if isinstance(artifact, File):
        return await File.new(
            {
                "contents": await artifact.contents(client),
                "executable": await artifact.executable(client),
            },
            client=client,
        )
    dependency = await artifact.artifact(client)
    artifact_path = await artifact.path(client)
    components = []
    if dependency is not None:
        components.extend([".."] * max(0, depth - 1))
        components.extend([".tangram", "store", dependency.id])
    if artifact_path is not None:
        components.append(artifact_path)
    assert components
    return await Symlink.new(path.join(*components), client=client)
