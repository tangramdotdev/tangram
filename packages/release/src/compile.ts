import * as path from "node:path";
import * as bootstrap from "./bootstrap.ts";
import * as file from "./file.ts";
import * as source from "./source.ts";
import * as stage from "./stage.ts";
import { binaryName, isDarwin, providerName, type Target } from "./target.ts";
import { info } from "./task.ts";
import * as tg from "./tg.ts";

/** Compile a release target with Cargo on the host, in its own target directory, where the rustc proxy compiles each crate in a sandbox, and stage it in release/ with the artifact of its files. */
export const compile = async (target: Target, options: { retry: boolean }) => {
	const { retry } = options;
	const commit = await source.revision();
	const host = target
		.replace(/-static$/, "")
		.replace("-darwin", "-apple-darwin")
		.replace("-linux-", "-unknown-linux-");

	// Give each target its own target directory, because Cargo locks a target directory for a whole build, so that targets that shared one would compile one at a time.
	const directory = path.resolve(
		process.env.CARGO_TARGET_DIR ?? "target",
		target,
	);
	await file.withTemporaryDirectory(
		stage.directory,
		".compile.",
		async (temporary) => {
			// Create the command, and run Cargo.
			const command = await tg.build(
				"./build.tg.ts",
				"release",
				{ commit, target },
				{ retry },
			);
			await tg.run(command, {
				env: { CARGO_TARGET_DIR: directory, TGRUSTC_RETRY: retry ? "1" : "0" },
				retry,
			});

			// Collect the executable, and the provider library for a macOS target, and check them out.
			const outputs = path.join(directory, host, "release");
			const executable = await tg.checkin(path.join(outputs, "tangram"));
			const provider = isDarwin(target)
				? await tg.checkin(path.join(outputs, "libtangram_vfs_provider.a"))
				: undefined;
			const artifact = await tg.buildArtifact(
				source.builds,
				"binary",
				{ executable, provider, target },
				{ retry },
			);
			const output = path.join(temporary, "output");
			await tg.checkout(artifact, output);
			await file.install(
				path.join(output, "tangram"),
				path.join(temporary, binaryName(target)),
				0o755,
			);
			const library = path.join(output, "libtangram_vfs_provider.a");
			if (isDarwin(target) && (await file.type(library)) === "file") {
				await file.install(
					library,
					path.join(temporary, providerName(target)),
					0o644,
				);
			}

			// Record the provenance of the files, which requires every file of the target, and stage them.
			await source.assertRevision(commit);
			await stage.record(
				temporary,
				target,
				commit,
				bootstrap.enabled ? undefined : artifact.id,
			);
			await stage.install(temporary, target, commit);
		},
	);
	info(`staged ${target}`);
};
