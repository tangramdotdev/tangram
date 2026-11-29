import { expect, test } from "bun:test";
import * as fs from "node:fs/promises";
import * as path from "node:path";
import * as stage from "../src/stage.ts";
import {
	type Context,
	commit,
	head,
	hostTarget,
	read,
	release,
	revision,
	stdout,
	timeout,
	withRelease,
} from "./util.ts";

const binary = (context: Context, target: string) =>
	path.join(context.path, "release", `tangram_${target}`);

test(
	"the compile stage stages the executable that the sandboxed build makes, stamped with the commit, and builds it again after a source edit",
	async () => {
		await withRelease(async (context) => {
			const target = hostTarget();
			let output = await release(context, [
				"--stage",
				"compile",
				"--target",
				target,
				"--retry",
			]);
			expect(output.stderr).not.toContain("error:");
			expect(output.exitCode).toBe(0);
			expect(await stdout(context, [binary(context, target)])).toBe(
				await head(context),
			);

			await fs.appendFile(path.join(context.path, "source.txt"), "\nedit\n");
			output = await release(context, [
				"--stage",
				"compile",
				"--target",
				target,
				"--retry",
			]);
			expect(output.exitCode).toBe(0);
			expect(await stdout(context, [binary(context, target)])).toBe(
				await revision(context),
			);
		});
	},
	timeout,
);

test(
	"packaging rejects a staged binary from an older source revision and a changed staged binary",
	async () => {
		await withRelease(async (context) => {
			// Select both macOS targets on a Mac, because packaging the universal macOS app requires both.
			const target = hostTarget();
			const targets = target.endsWith("-darwin")
				? ["aarch64-darwin", "x86_64-darwin"]
				: [target];
			const flags = targets.flatMap((target) => ["--target", target]);
			let output = await release(context, ["--stage", "compile", ...flags]);
			expect(output.exitCode).toBe(0);

			// Reject an old binary after the source changes.
			const source = path.join(context.path, "source.txt");
			const original = await read(context, "source.txt");
			await Bun.write(source, `${original}\nedit\n`);
			output = await release(context, [
				"--stage",
				"package",
				"--no-sign",
				"--version",
				"0.0.0",
				...flags,
			]);
			expect(output.exitCode).not.toBe(0);
			expect(output.stderr).toContain(
				"does not match the current source revision",
			);
			await Bun.write(source, original);

			// Reject a modified staged binary.
			await fs.rm(binary(context, target));
			await Bun.write(binary(context, target), "modified binary");
			output = await release(context, [
				"--stage",
				"package",
				"--no-sign",
				"--version",
				"0.0.0",
				...flags,
			]);
			expect(output.exitCode).not.toBe(0);
			expect(output.stderr).toContain("checksum does not match");
			expect(await Bun.file(`${binary(context, target)}.tar.gz`).exists()).toBe(
				false,
			);
		});
	},
	timeout,
);

test(
	"a compiled macOS target without its provider library does not replace a previously staged tangram executable and VFS provider library",
	async () => {
		await withRelease(async (context) => {
			const script =
				'out="$CARGO_TARGET_DIR/aarch64-apple-darwin/release" && mkdir -p "$out" && echo "new tangram" > "$out/tangram" && chmod +x "$out/tangram"';
			await Bun.write(
				path.join(context.path, "build.tg.ts"),
				`export const release = (arg: { commit: string; target: string }) => tg.command({ args: ["-c", ${JSON.stringify(script)}], executable: "/bin/sh" });\n`,
			);
			await commit(context, "omit the provider");
			const target = "aarch64-darwin";
			const directory = path.join(context.path, "release");
			await fs.mkdir(directory);
			await Bun.write(
				path.join(directory, "tangram_aarch64-darwin"),
				"old tangram",
			);
			await Bun.write(
				path.join(directory, "libtangram_vfs_provider_aarch64-darwin.a"),
				"old provider",
			);
			await stage.record(directory, target, await head(context), "dir_0");

			const output = await release(context, [
				"--stage",
				"compile",
				"--target",
				target,
			]);
			expect(output.exitCode).not.toBe(0);
			expect(await read(context, "release/tangram_aarch64-darwin")).toBe(
				"old tangram",
			);
			expect(
				await read(context, "release/libtangram_vfs_provider_aarch64-darwin.a"),
			).toBe("old provider");
		});
	},
	timeout,
);
