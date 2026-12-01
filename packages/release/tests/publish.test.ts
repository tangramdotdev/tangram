import { expect, test } from "bun:test";
import * as fs from "node:fs/promises";
import * as path from "node:path";
import { sha256 } from "../src/file.ts";
import {
	type Context,
	commit,
	exists,
	head,
	published,
	read,
	release,
	state,
	stdout,
	timeout,
	withRelease,
} from "./util.ts";

const linux = process.platform === "linux";
const x86_64Linux = linux && process.arch === "x64";

const edit = async (context: Context, cwd?: string) => {
	await fs.appendFile(path.join(cwd ?? context.path, "source.txt"), "\nedit\n");
	await commit(context, "edit", cwd);
};

const bucketFile = (context: Context, name: string) =>
	Bun.file(path.join(state(context), "bucket/stable", name)).text();

test.skipIf(!x86_64Linux)(
	"two machines that publish disjoint targets of a release from the same commit each add their targets, and the second regenerates the indexes over the targets of both",
	async () => {
		await withRelease(async (context) => {
			const other = path.join(context.temporary, "other");
			await stdout(context, ["git", "clone", "-q", context.path, other]);

			// Publish one target from each checkout.
			let output = await release(context, [
				"--version",
				"1.0.0",
				"--target",
				"x86_64-linux-gnu",
			]);
			expect(output.stderr).not.toContain("error:");
			expect(output.exitCode).toBe(0);
			output = await release(
				context,
				[
					"--version",
					"1.0.0",
					"--target",
					"aarch64-linux-gnu",
					"--allow-no-smoke",
				],
				other,
			);
			expect(output.stderr).not.toContain("error:");
			expect(output.exitCode).toBe(0);

			// The apt and rpm repositories cover the signed packages of both targets.
			const compiled = `tarball of #!/bin/sh\necho ${await head(context)}\n`;
			expect(await bucketFile(context, "apt/Packages")).toBe(
				`tangram_1.0.0_amd64.deb: x86_64-linux-gnu 1.0.0 from ${compiled}\ntangram_1.0.0_arm64.deb: aarch64-linux-gnu 1.0.0 from ${compiled}`,
			);
			expect(await bucketFile(context, "apt/InRelease")).toBe("signed release");
			expect(await bucketFile(context, "apt/Release.gpg")).toBe(
				"signature of release",
			);
			const repomd = await bucketFile(context, "rpm/repodata/repomd.xml");
			expect(await bucketFile(context, "rpm/repodata/repomd.xml.asc")).toBe(
				`signature of ${repomd}`,
			);
			const primary = /href="([^"]+)"/.exec(repomd)![1]!;
			expect(await bucketFile(context, `rpm/${primary}`)).toBe(
				`tangram-1.0.0-1.aarch64.rpm: aarch64-linux-gnu 1.0.0 from ${compiled} signed\ntangram-1.0.0-1.x86_64.rpm: x86_64-linux-gnu 1.0.0 from ${compiled} signed`,
			);

			// The image index and the AUR recipe cover both architectures.
			const { github, registry } = await published(context);
			const images = [
				"ghcr.io/tangramdotdev/tangram:1.0.0-amd64",
				"ghcr.io/tangramdotdev/tangram:1.0.0-arm64",
			];
			expect(registry.indexes["ghcr.io/tangramdotdev/tangram:1.0.0"]).toEqual(
				images,
			);
			expect(registry.indexes["ghcr.io/tangramdotdev/tangram:latest"]).toEqual(
				images,
			);
			const recipe = JSON.parse(
				await stdout(
					context,
					["git", "show", "master:PKGBUILD"],
					path.join(state(context), "aur.git"),
				),
			) as { archives: Record<string, string> };
			expect(Object.keys(recipe.archives).sort()).toEqual([
				"aarch64",
				"x86_64",
			]);
			expect(recipe.archives.x86_64).toBe(
				sha256(await read(context, "release/tangram_x86_64-linux-gnu.tar.gz")),
			);

			// The GitHub release is published with the tarballs and notes of both targets.
			const githubRelease = github["v1.0.0"]!;
			expect(Object.keys(githubRelease.assets).sort()).toEqual([
				"tangram_aarch64-linux-gnu.tar.gz",
				"tangram_x86_64-linux-gnu.tar.gz",
			]);
			expect(githubRelease.isDraft).toBe(false);
			expect(githubRelease.notes).toContain("- aarch64-linux-gnu");
			expect(githubRelease.notes).toContain("- x86_64-linux-gnu");
		});
	},
	timeout,
);

test.skipIf(!x86_64Linux)(
	"a run from another commit merges its targets with the published release, and replaces the targets that it publishes again",
	async () => {
		await withRelease(async (context) => {
			const first = `tarball of #!/bin/sh\necho ${await head(context)}\n`;
			let output = await release(context, [
				"--version",
				"1.0.0",
				"--target",
				"x86_64-linux-gnu",
			]);
			expect(output.stderr).not.toContain("error:");
			expect(output.exitCode).toBe(0);

			// Commit a change, move the tag to it, and add another target from the new commit.
			await edit(context);
			await stdout(context, ["git", "tag", "-f", "v1.0.0"]);
			const second = `tarball of #!/bin/sh\necho ${await head(context)}\n`;
			output = await release(context, [
				"--version",
				"1.0.0",
				"--target",
				"aarch64-linux-gnu",
				"--allow-no-smoke",
			]);
			expect(output.stderr).not.toContain("error:");
			expect(output.exitCode).toBe(0);
			expect(await bucketFile(context, "apt/Packages")).toBe(
				`tangram_1.0.0_amd64.deb: x86_64-linux-gnu 1.0.0 from ${first}\ntangram_1.0.0_arm64.deb: aarch64-linux-gnu 1.0.0 from ${second}`,
			);

			// Publish the first target again from the new commit.
			output = await release(context, [
				"--version",
				"1.0.0",
				"--target",
				"x86_64-linux-gnu",
			]);
			expect(output.stderr).not.toContain("error:");
			expect(output.exitCode).toBe(0);
			expect(await bucketFile(context, "apt/Packages")).toBe(
				`tangram_1.0.0_amd64.deb: x86_64-linux-gnu 1.0.0 from ${second}\ntangram_1.0.0_arm64.deb: aarch64-linux-gnu 1.0.0 from ${second}`,
			);
			const githubRelease = (await published(context)).github["v1.0.0"]!;
			expect(
				githubRelease.assets["tangram_x86_64-linux-gnu.tar.gz"]!.digest,
			).toBe(
				`sha256:${sha256(await read(context, "release/tangram_x86_64-linux-gnu.tar.gz"))}`,
			);
		});
	},
	timeout,
);

test.skipIf(!x86_64Linux)(
	"publishing the same targets again from the same commit replaces them, and leaves the release as the first run published it",
	async () => {
		await withRelease(async (context) => {
			const args = [
				"--version",
				"1.0.0",
				"--target",
				"x86_64-linux-gnu",
				"--target",
				"x86_64-linux-musl",
			];
			let output = await release(context, args);
			expect(output.stderr).not.toContain("error:");
			expect(output.exitCode).toBe(0);
			const before = await published(context);
			expect(before.aur.length).toBe(1);
			expect(
				await bucketFile(context, "apk/x86_64/APKINDEX.tar.gz"),
			).toStartWith("tangramdotdev-1.0.0-r0.apk: x86_64-linux-musl 1.0.0 from");

			output = await release(context, args);
			expect(output.exitCode).toBe(0);
			expect(await published(context)).toEqual(before);
		});
	},
	timeout,
);

test.skipIf(!linux)(
	"publishing refuses targets that were compiled from a commit other than the one that the release's tag points at, and publishes nothing",
	async () => {
		await withRelease(async (context) => {
			const compiled = await head(context);
			let output = await release(context, [
				"--stage",
				"compile",
				"--stage",
				"package",
				"--version",
				"1.0.0",
				"--target",
				"x86_64-linux-gnu",
			]);
			expect(output.stderr).not.toContain("error:");
			expect(output.exitCode).toBe(0);

			// Commit a change, and move the tag to it with an annotated tag.
			await edit(context);
			await stdout(context, [
				"git",
				"tag",
				"-f",
				"-a",
				"-m",
				"v1.0.0",
				"v1.0.0",
			]);
			const commit_ = await head(context);
			output = await release(context, [
				"--stage",
				"publish",
				"--allow-no-smoke",
				"--version",
				"1.0.0",
				"--target",
				"x86_64-linux-gnu",
			]);
			expect(output.exitCode).not.toBe(0);
			expect(output.stderr).toContain(
				`the GitHub tag v1.0.0 points at commit ${commit_}, so this run from ${compiled} cannot publish it`,
			);
			const after = await published(context);
			expect(after.bucket).toEqual({});
			expect(after.github).toEqual({});
		});
	},
	timeout,
);

test(
	"a run from a commit other than the one that the release's tag points at refuses to publish before it compiles anything",
	async () => {
		await withRelease(async (context) => {
			const tagged = await head(context);
			await edit(context);
			const commit_ = await head(context);
			const output = await release(context, [
				"--version",
				"1.0.0",
				"--allow-no-smoke",
			]);
			expect(output.exitCode).not.toBe(0);
			expect(output.stderr).toContain(
				`the GitHub tag v1.0.0 points at commit ${tagged}, so this run from ${commit_} cannot publish it`,
			);
			expect(await exists(context, "release")).toBe(false);
		});
	},
	timeout,
);

test.skipIf(!x86_64Linux)(
	"the smoke stage runs after the package stage and before the publish stage, so that a failed smoke test leaves the packages and publishes nothing",
	async () => {
		await withRelease(
			async (context) => {
				const output = await release(context, [
					"--version",
					"1.0.0",
					"--target",
					"x86_64-linux-gnu",
				]);
				expect(output.exitCode).not.toBe(0);
				expect(output.stderr).toContain("the smoke test failed");
				expect(
					await exists(context, "release/apt/tangram_1.0.0_amd64.deb"),
				).toBe(true);
				expect(await exists(context, "release/apt/Packages")).toBe(true);
				const after = await published(context);
				expect(after.github["v1.0.0"]).toBeUndefined();
				expect(after.bucket["stable/apt/Packages"]).toBeUndefined();
			},
			{
				// Make the smoke tests fail in the commit that the tag points at.
				edit: async (repository) => {
					const builds = path.join(repository, "packages/release/build.tg.ts");
					const text = await Bun.file(builds).text();
					const failing = text.replace(
						/export const test = [\s\S]*?\n\}\) => [^\n]*\n/,
						'export const test = () => {\n\tthrow new Error("the smoke test failed");\n};\n',
					);
					expect(failing).not.toBe(text);
					await Bun.write(builds, failing);
				},
			},
		);
	},
	timeout,
);
