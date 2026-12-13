import * as fs from "node:fs/promises";
import * as os from "node:os";
import * as path from "node:path";
import * as bootstrap from "./bootstrap.ts";
import * as file from "./file.ts";
import * as process_ from "./process.ts";
import * as source from "./source.ts";
import { info } from "./task.ts";
import * as tg from "./tg.ts";

/** The repository of the container image. */
export const repository = "ghcr.io/tangramdotdev/tangram";

/** The Docker platforms of the image and their hosts. */
export const platforms = {
	"linux/amd64": "x86_64-unknown-linux-gnu",
	"linux/arm64": "aarch64-unknown-linux-gnu",
} as const;

export type Platform = keyof typeof platforms;

/** Build the image for one platform and load it into Docker under the tag. */
export const build = async (arg: {
	fast: boolean;
	platform?: Platform | undefined;
	tag: string | undefined;
}) => {
	const commit = await source.revision();
	const tag = arg.tag ?? `${repository}:${commit}`;
	await load(arg.platform ?? hostPlatform(), tag, arg.fast, commit);
};

/** Build the image for one platform and save it under release/image/, with the name and the tag that the release uses. */
export const package_ = async (platform: Platform, version: string) => {
	const architecture = platform.split("/")[1]!;
	const tag = `${repository}:${version.replace(/[^0-9A-Za-z_.-]/g, "-")}-${architecture}`;
	await load(platform, tag, false, await source.revision());
	const destination = path.resolve("release/image");
	await file.withTemporaryDirectory(
		destination,
		".image.",
		async (temporary) => {
			const name = `tangram_${version}_${architecture}.tar`;
			const archive = path.join(temporary, name);
			await process_.exec(["docker", "save", "--output", archive, tag]);
			await fs.chmod(archive, 0o644);
			const output = path.join(destination, name);
			await file.place(archive, output);
			info(`packaged ${output} as ${tag}`);
		},
	);
};

/** Build the image for every platform, push each one, and publish an index of them under the tag. */
export const publish = async (tag: string | undefined) => {
	const commit = await source.revision();
	tag ??= `${repository}:${commit}`;
	const tags: Array<string> = [];
	for (const platform of Object.keys(platforms) as Array<Platform>) {
		const architecture = platform.split("/")[1]!;
		const platformTag = `${tag}-${architecture}`;
		await load(platform, platformTag, false, commit);
		await process_.exec(["docker", "push", platformTag]);
		tags.push(platformTag);
	}
	await process_.exec([
		"docker",
		"buildx",
		"imagetools",
		"create",
		"--tag",
		tag,
		...tags,
	]);
};

/** Check whether a string is a platform of the image. */
export const isPlatform = (value: string): value is Platform =>
	Object.keys(platforms).includes(value);

/** Build the image for a platform and load it into Docker under a tag. */
const load = async (
	platform: Platform,
	tag: string,
	fast: boolean,
	commit: string,
) => {
	if (bootstrap.enabled) {
		// Send only the files that Git does not ignore, because the checkout can hold large local files.
		const build = [
			"docker",
			"build",
			"--build-arg",
			`TANGRAM_CLI_COMMIT_HASH=${commit}`,
			"--build-arg",
			`PROFILE=${fast ? "fast" : "release"}`,
			"--file",
			"packages/release/image/Dockerfile",
			"--load",
			"--platform",
			platform,
			"--tag",
			tag,
			"-",
		];
		const context = `git ls-files -z --cached --others --exclude-standard | while IFS= read -r -d '' file; do if [ -e "$file" ] || [ -L "$file" ]; then printf '%s\\0' "$file"; fi; done | COPYFILE_DISABLE=1 tar --null -T - -cf -`;
		await process_.exec([
			"bash",
			"-euo",
			"pipefail",
			"-c",
			`${context} | "$@"`,
			"_",
			...build,
		]);
		info(`loaded ${tag} for ${platform}`);
		return;
	}
	if (process.platform !== "linux") {
		throw new Error("building the container image with Tangram requires Linux");
	}
	const host = platforms[platform];

	// Compile the image's executable, which reports the commit of this checkout, with Cargo in its own target directory, where the rustc proxy compiles each crate in a sandbox.
	const target = host.replace("-unknown-linux-gnu", "-linux-gnu");
	const arg = {
		commit,
		image: true,
		...(fast ? { profile: "fast" } : {}),
		target,
	};
	const directory = path.resolve(
		process.env.CARGO_TARGET_DIR ?? "target",
		"image",
	);
	const command = await tg.build("./build.tg.ts", "release", arg);
	await tg.run(command, { env: { CARGO_TARGET_DIR: directory } });
	const profile = fast ? "fast" : "release";
	const executable = await tg.checkin(
		path.join(directory, host, profile, "tangram"),
	);
	const release = await tg.buildArtifact(source.builds, "binary", {
		executable,
		image: true,
		target,
	});

	// Build the image. Name the host only for a cross build, because std spells a native host like the machine.
	const imageArg =
		platform === hostPlatform() ? { release } : { host, release };
	const temporary = await fs.mkdtemp(path.join(os.tmpdir(), "tangram-image-"));
	try {
		const image = path.join(temporary, "image.tar");
		await tg.buildCheckout("./build.tg.ts", "image", imageArg, image);

		// Load the image, which has no name of its own, and tag it.
		const loaded = await process_.text(["docker", "load", "--input", image]);
		const id = /sha256:([0-9a-f]+)/.exec(loaded.split("\n").at(-1) ?? "")?.[1];
		if (id === undefined) {
			throw new Error("expected the ID of the loaded image");
		}
		await process_.exec(["docker", "tag", id, tag]);
	} finally {
		await file.remove(temporary);
	}
	info(`loaded ${tag} for ${platform}`);
};

/** Get the Docker platform of this machine. */
const hostPlatform = (): Platform => {
	switch (process.arch) {
		case "arm64": {
			return "linux/arm64";
		}
		case "x64": {
			return "linux/amd64";
		}
		default: {
			throw new Error(`unsupported machine ${process.arch}`);
		}
	}
};
