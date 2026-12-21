import config from "../.cargo" with { type: "directory" };
import lock from "../Cargo.lock" with { type: "file" };
import manifest from "../Cargo.toml" with { type: "file" };
import bunConfig from "../bunfig.toml" with { type: "file" };
import packages from "../packages" with { type: "directory" };
import pyproject from "../pyproject.toml" with { type: "file" };
import toolchain from "../rust-toolchain.toml" with { type: "file" };
import uvLock from "../uv.lock" with { type: "file" };
import { manifests } from "./node.tg.ts";

/** Assemble the workspace from the Rust crates and the files their build scripts read. */
export const workspace = async () => {
	const toml = tg.encoding.toml.decode(await manifest.text) as {
		workspace: { members: string[] };
	};
	const members = toml.workspace.members;
	const root = await tg.directory({ packages });

	// A parent crate already includes its nested crates.
	const crates: Record<string, Promise<tg.Artifact>> = {};
	for (const member of members) {
		if (members.some((parent) => member.startsWith(parent + "/"))) continue;
		crates[member] = root.get(member);
	}

	// The runtimes share their directories with the repository's check and format commands.
	const runtime = (name: string, extra: string) =>
		Object.fromEntries(
			["Cargo.toml", "build.rs", "src", extra].map((path) => [
				path,
				packages.get(tg.path.join(name, path)),
			]),
		);
	return tg.directory(manifests, {
		".cargo": config,
		"Cargo.lock": lock,
		"Cargo.toml": manifest,
		"bunfig.toml": bunConfig,
		"pyproject.toml": pyproject,
		"rust-toolchain.toml": toolchain,
		"uv.lock": uvLock,
		...crates,
		"packages/javascript": runtime("javascript", "tsconfig.json"),
		"packages/python": runtime("python", "packages"),
		"packages/clients/javascript/src": packages.get("clients/javascript/src"),
		"packages/clients/javascript/tsconfig.json": packages.get(
			"clients/javascript/tsconfig.json",
		),
		"packages/clients/python/src": packages.get("clients/python/src"),
		"packages/clients/python/pyproject.toml": packages.get(
			"clients/python/pyproject.toml",
		),
	});
};
