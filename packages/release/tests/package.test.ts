import { expect, test } from "bun:test";
import * as fs from "node:fs/promises";
import * as path from "node:path";
import { sha256 } from "../src/file.ts";
import * as stage from "../src/stage.ts";
import { exists, head, read, release, timeout, withRelease } from "./util.ts";

test.skipIf(process.platform !== "linux")(
	"the package stage without signing builds each Linux target's packages from the compiled artifact, and generates the unsigned repository metadata over exactly this release's packages, replacing the metadata and the signatures of an earlier packaging",
	async () => {
		await withRelease(async (context) => {
			const commit = await head(context);

			// Leave the metadata, a signature, and a package of an earlier packaging.
			const directory = path.join(context.path, "release");
			await fs.mkdir(path.join(directory, "apt"), { recursive: true });
			await fs.mkdir(path.join(directory, "rpm/repodata"), { recursive: true });
			await Bun.write(path.join(directory, "apt/InRelease"), "stale");
			await Bun.write(
				path.join(directory, "rpm/repodata/stale-primary.xml.zst"),
				"stale",
			);
			await Bun.write(
				path.join(directory, "apt/tangram_0.0.1_amd64.deb"),
				"stale",
			);

			const output = await release(context, [
				"--stage",
				"compile",
				"--stage",
				"package",
				"--no-sign",
				"--target",
				"x86_64-linux-gnu",
				"--target",
				"x86_64-linux-musl",
			]);
			expect(output.stderr).not.toContain("error:");
			expect(output.exitCode).toBe(0);

			// Each package holds the tarball of the compiled executable.
			const compiled = `tarball of #!/bin/sh\necho ${commit}\n`;
			const tarball = await read(
				context,
				"release/tangram_x86_64-linux-gnu.tar.gz",
			);
			expect(tarball).toBe(compiled);
			expect(await read(context, "release/apt/tangram_0.0.0_amd64.deb")).toBe(
				`x86_64-linux-gnu 0.0.0 from ${compiled}`,
			);
			expect(
				await read(context, "release/rpm/tangram-0.0.0-1.x86_64.rpm"),
			).toBe(`x86_64-linux-gnu 0.0.0 from ${compiled}`);
			expect(
				await read(context, "release/apk/x86_64/tangramdotdev-0.0.0-r0.apk"),
			).toBe(`x86_64-linux-musl 0.0.0 from ${compiled}`);

			// The container image of the GNU target is saved under release/image/.
			expect(
				await exists(context, "release/image/tangram_0.0.0_amd64.tar"),
			).toBe(true);

			// The AUR recipe has the checksum of the GNU tarball.
			const recipe = JSON.parse(
				await read(context, "release/aur/PKGBUILD"),
			) as {
				archives: Record<string, string>;
			};
			expect(recipe.archives.x86_64).toBe(sha256(tarball));
			expect(await read(context, "release/aur/.SRCINFO")).toBe("srcinfo");

			// The metadata covers only this release's packages, and the earlier metadata and signature are gone.
			expect(await read(context, "release/apt/Packages")).toBe(
				`tangram_0.0.0_amd64.deb: x86_64-linux-gnu 0.0.0 from ${compiled}`,
			);
			const repomd = await read(context, "release/rpm/repodata/repomd.xml");
			const primary = /href="([^"]+)"/.exec(repomd)![1]!;
			expect(await read(context, path.join("release/rpm", primary))).toBe(
				`tangram-0.0.0-1.x86_64.rpm: x86_64-linux-gnu 0.0.0 from ${compiled}`,
			);
			expect(await read(context, "release/apk/x86_64/APKINDEX.tar.gz")).toBe(
				`tangramdotdev-0.0.0-r0.apk: x86_64-linux-musl 0.0.0 from ${compiled}`,
			);
			expect(await exists(context, "release/apt/InRelease")).toBe(false);
			expect(
				(await fs.readdir(path.join(directory, "rpm/repodata"))).sort(),
			).toEqual([path.basename(primary), "repomd.xml"]);
		});
	},
	timeout,
);

test.skipIf(process.platform === "linux")(
	"the package stage fails before it packages anything when it would build a container image on a machine that is not Linux",
	async () => {
		await withRelease(async (context) => {
			const target = "x86_64-linux-gnu";
			const directory = path.join(context.path, "release");
			await fs.mkdir(directory);
			await Bun.write(path.join(directory, `tangram_${target}`), "binary");
			await fs.chmod(path.join(directory, `tangram_${target}`), 0o755);
			await stage.record(directory, target, await head(context), "dir_0");
			const output = await release(context, [
				"--stage",
				"package",
				"--no-sign",
				"--target",
				target,
			]);
			expect(output.exitCode).not.toBe(0);
			expect(output.stderr).toContain(
				"building the container image for x86_64-linux-gnu requires Linux",
			);
			expect(await exists(context, `release/tangram_${target}.tar.gz`)).toBe(
				false,
			);
		});
	},
	timeout,
);

test(
	"packaging the universal macOS app with only one macOS target fails before it packages anything, whether the target is selected or is the only one staged",
	async () => {
		await withRelease(async (context) => {
			const target = "aarch64-darwin";
			const directory = path.join(context.path, "release");
			await fs.mkdir(directory);
			await Bun.write(path.join(directory, `tangram_${target}`), "binary");
			await fs.chmod(path.join(directory, `tangram_${target}`), 0o755);
			await Bun.write(
				path.join(directory, `libtangram_vfs_provider_${target}.a`),
				"provider",
			);
			await stage.record(directory, target, await head(context), "dir_0");

			let output = await release(context, [
				"--stage",
				"package",
				"--no-sign",
				"--version",
				"0.0.0",
				"--target",
				target,
			]);
			expect(output.exitCode).not.toBe(0);
			expect(output.stderr).toContain(
				"packaging the universal macOS app requires both aarch64-darwin and x86_64-darwin",
			);
			expect(await exists(context, `release/tangram_${target}.tar.gz`)).toBe(
				false,
			);

			output = await release(context, [
				"--stage",
				"package",
				"--no-sign",
				"--version",
				"0.0.0",
			]);
			expect(output.exitCode).not.toBe(0);
			expect(output.stderr).toContain(
				"so compile and select x86_64-darwin too",
			);
			expect(await exists(context, `release/tangram_${target}.tar.gz`)).toBe(
				false,
			);
		});
	},
	timeout,
);
