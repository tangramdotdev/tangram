import * as tg from "./index.ts";

/** Bundle an artifact. */
export let bundle = async (
	artifact: tg.Unresolved<tg.Artifact>,
): Promise<tg.Artifact> => {
	artifact = await tg.resolve(artifact);
	tg.assert(tg.Artifact.is(artifact));
	await artifact.store();
	let dependencies = new Map<tg.Artifact.Id, tg.Artifact>();
	await collectDependencies(artifact, dependencies);
	if (dependencies.size === 0) {
		return artifact;
	}
	tg.assert(artifact instanceof tg.Directory);
	let entries: Record<string, tg.Artifact> = {};
	for (let [id, dependency] of [...dependencies].sort(([a], [b]) =>
		a.localeCompare(b),
	)) {
		entries[id] = await removeDependencies(dependency, 3);
	}
	let store = await tg.directory(entries);
	let output = await removeDependencies(artifact, 0);
	tg.assert(output instanceof tg.Directory);
	return await tg.directory(output, {
		".tangram": {
			store,
		},
	});
};

let collectDependencies = async (
	artifact: tg.Artifact,
	dependencies: Map<tg.Artifact.Id, tg.Artifact>,
): Promise<void> => {
	if (artifact instanceof tg.Directory) {
		for (let child of Object.values(await artifact.entries)) {
			await collectDependencies(child, dependencies);
		}
	} else if (artifact instanceof tg.File) {
		for (let dependency of await artifact.dependencyObjects) {
			if (!tg.Artifact.is(dependency) || dependencies.has(dependency.id)) {
				continue;
			}
			dependencies.set(dependency.id, dependency);
			await collectDependencies(dependency, dependencies);
		}
	} else {
		let dependency = await artifact.artifact;
		if (dependency !== null && !dependencies.has(dependency.id)) {
			dependencies.set(dependency.id, dependency);
			await collectDependencies(dependency, dependencies);
		}
	}
};

let removeDependencies = async (
	artifact: tg.Artifact,
	depth: number,
): Promise<tg.Artifact> => {
	if (artifact instanceof tg.Directory) {
		let entries = Object.fromEntries(
			await Promise.all(
				Object.entries(await artifact.entries).map(async ([name, artifact]) => [
					name,
					await removeDependencies(artifact, depth + 1),
				]),
			),
		);
		return await tg.directory(entries);
	} else if (artifact instanceof tg.File) {
		return await tg.file({
			contents: await artifact.contents,
			executable: await artifact.executable,
		});
	} else {
		let dependency = await artifact.artifact;
		let path = await artifact.path;
		let components: Array<string> = [];
		if (dependency !== null) {
			for (let index = 0; index < Math.max(0, depth - 1); index++) {
				components.push("..");
			}
			components.push(".tangram", "store", dependency.id);
		}
		if (path !== null) {
			components.push(path);
		}
		tg.assert(components.length > 0);
		return await tg.symlink(tg.path.join(...components));
	}
};
