import { expect, test } from "bun:test";
import { exists, published, release, timeout, withRelease } from "./util.ts";

const x86_64Linux = process.platform === "linux" && process.arch === "x64";

test(
	"a release publishes by default, so a run without what publishing requires fails before it compiles or packages anything",
	async () => {
		await withRelease(async (context) => {
			let output = await release(context, []);
			expect(output.exitCode).not.toBe(0);
			expect(output.stderr).toContain("publishing requires --version");
			expect(output.stderr).toContain("--stage compile --stage package");
			expect(await exists(context, "release")).toBe(false);

			output = await release(context, ["--version", "1.0.0", "--no-sign"]);
			expect(output.exitCode).not.toBe(0);
			expect(output.stderr).toContain("publishing requires signed packaging");
			expect(await exists(context, "release")).toBe(false);
		});
	},
	timeout,
);

test.skipIf(!x86_64Linux)(
	"a release that would publish a target that this machine cannot smoke test, or publish without the smoke stage, refuses before any work starts, and publishes with --allow-no-smoke",
	async () => {
		await withRelease(async (context) => {
			let output = await release(context, [
				"--version",
				"1.0.0",
				"--target",
				"aarch64-linux-gnu",
			]);
			expect(output.exitCode).not.toBe(0);
			expect(output.stderr).toContain(
				"this machine cannot smoke test aarch64-linux-gnu",
			);
			expect(output.stderr).toContain("--allow-no-smoke");
			expect(await exists(context, "release")).toBe(false);

			output = await release(context, [
				"--stage",
				"publish",
				"--version",
				"1.0.0",
				"--target",
				"x86_64-linux-gnu",
			]);
			expect(output.exitCode).not.toBe(0);
			expect(output.stderr).toContain("publishing requires the smoke stage");
			expect(await exists(context, "release")).toBe(false);

			output = await release(context, [
				"--version",
				"1.0.0",
				"--target",
				"aarch64-linux-gnu",
				"--allow-no-smoke",
			]);
			expect(output.stderr).not.toContain("error:");
			expect(output.exitCode).toBe(0);
			const { github } = await published(context);
			expect(Object.keys(github["v1.0.0"]!.assets)).toEqual([
				"tangram_aarch64-linux-gnu.tar.gz",
			]);
		});
	},
	timeout,
);
