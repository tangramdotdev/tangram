import * as path from "node:path";
import * as process_ from "./process.ts";

/** The root of the repository, which is the release's working directory. */
export const root = path.resolve(import.meta.dir, "../../..");

/** The module of the sandboxed packaging builds. */
export const builds = "./packages/release/build.tg.ts";

/** Get the source revision of the checkout: its commit when it is clean, or else the Git tree hash of its contents, as `scripts/version.py` computes it. */
export const revision = () => process_.text(["python3", "scripts/version.py"]);

/** Read the version of the Cargo workspace. */
export const workspaceVersion = async () => {
	const manifest = Bun.TOML.parse(await Bun.file("Cargo.toml").text()) as {
		workspace?: { package?: { version?: string } };
	};
	const version = manifest.workspace?.package?.version;
	if (version === undefined) {
		throw new Error("expected a workspace version in Cargo.toml");
	}
	return version;
};

/** Reject source edits made while the release was compiling. */
export const assertRevision = async (commit: string) => {
	if ((await revision()) !== commit) {
		throw new Error(
			"the source changed during compilation; compile the target again",
		);
	}
};
