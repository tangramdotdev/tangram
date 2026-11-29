/** Stand in for the cf, gh, and docker commands that a release runs, keeping their state in a directory. Run as `bun services.ts <state> <cf|docker|gh> [args...]`. */
import * as fs from "node:fs/promises";
import * as path from "node:path";
import { sha256File } from "../src/file.ts";

/** The state of the container registry stand-in: the images that Docker loaded and tagged, the tags that it pushed, and the indexes of pushed tags. */
export type Registry = {
	images: Record<string, string>;
	indexes: Record<string, Array<string>>;
	pushed: Record<string, string>;
};

/** An asset of a GitHub release. */
export type GithubAsset = {
	digest: string;
	state: string;
};

/** A GitHub release. */
export type GithubRelease = {
	assets: Record<string, GithubAsset>;
	databaseId: number;
	isDraft: boolean;
	isPrerelease: boolean;
	notes: string;
};

/** The archive that the docker stand-in saves, which names the image and its tag. */
type SavedImage = {
	id: string;
	tag: string;
};

/** The name of the package bucket, which the cf stand-in keeps in the state's bucket directory. */
const packageBucket = "pkgs-tangram-dev";

export const main = async (args: Array<string>) => {
	const [state, command, ...rest] = args;
	if (state === undefined) {
		fail("expected the state directory");
	}
	switch (command) {
		case "cf": {
			await cf(state, rest);
			break;
		}
		case "docker": {
			await docker(state, rest);
			break;
		}
		case "gh": {
			await gh(state, rest);
			break;
		}
		default: {
			fail(`unexpected command ${command}`);
		}
	}
};

/** Read a JSON file of the state, or get a default. */
export const load = async <T>(file: string, value: T): Promise<T> =>
	(await Bun.file(file).exists())
		? (JSON.parse(await Bun.file(file).text()) as T)
		: value;

const save = async (file: string, value: unknown) => {
	await Bun.write(file, `${JSON.stringify(value, null, 2)}\n`);
};

const option = (args: Array<string>, name: string) => {
	const value = args[args.indexOf(name) + 1];
	if (value === undefined) {
		fail(`expected ${name}`);
	}
	return value;
};

function fail(message: string): never {
	console.error(message);
	process.exit(1);
}

/** Put an object in the package bucket, and accept a cache purge. */
const cf = async (state: string, args: Array<string>) => {
	if (args[0] === "r2" && args[1] === "objects" && args[2] === "put") {
		if (option(args, "--bucket-name") !== packageBucket) {
			fail("the stand-in has only the package bucket");
		}
		const destination = path.join(state, "bucket", args[3]!);
		await fs.mkdir(path.dirname(destination), { recursive: true });
		await fs.copyFile(option(args, "--file"), destination);
	} else if (!(args[0] === "cache" && args[1] === "purge")) {
		fail(`unexpected cf command: ${args.join(" ")}`);
	}
};

/** Load, tag, save, and push images, and index pushed images. */
const docker = async (state: string, args: Array<string>) => {
	const registryPath = path.join(state, "registry.json");
	const registry = await load<Registry>(registryPath, {
		images: {},
		indexes: {},
		pushed: {},
	});
	const [action] = args;
	if (action === "load" && args[1] === "--input") {
		// Load a saved archive under its tag, or an image built by Tangram, which has no name, under its ID.
		const input = args[2]!;
		const text = await Bun.file(input).text();
		let saved: SavedImage | undefined;
		try {
			saved = JSON.parse(text) as SavedImage;
		} catch {
			saved = undefined;
		}
		if (saved !== undefined) {
			registry.images[saved.tag] = saved.id;
			console.log(`Loaded image: ${saved.tag}`);
		} else {
			const id = await sha256File(input);
			registry.images[id] = id;
			console.log(`Loaded image ID: sha256:${id}`);
		}
	} else if (action === "tag") {
		const id = registry.images[args[1]!];
		if (id === undefined) {
			fail(`no image ${args[1]}`);
		}
		registry.images[args[2]!] = id!;
	} else if (action === "save" && args[1] === "--output") {
		const tag = args[3]!;
		const id = registry.images[tag];
		if (id === undefined) {
			fail(`no image ${tag}`);
		}
		const saved: SavedImage = { id: id!, tag };
		await Bun.write(args[2]!, JSON.stringify(saved));
	} else if (action === "push") {
		const id = registry.images[args[1]!];
		if (id === undefined) {
			fail(`no loaded image ${args[1]}`);
		}
		registry.pushed[args[1]!] = id!;
	} else if (
		action === "buildx" &&
		args[1] === "imagetools" &&
		args[2] === "create"
	) {
		const tags: Array<string> = [];
		const sources: Array<string> = [];
		for (let index = 3; index < args.length; index++) {
			if (args[index] === "--tag") {
				tags.push(args[++index]!);
			} else {
				sources.push(args[index]!);
			}
		}
		for (const source of sources) {
			if (!(source in registry.pushed)) {
				fail(`no pushed image ${source}`);
			}
		}
		for (const tag of tags) {
			registry.indexes[tag] = sources;
		}
	} else {
		fail(`unexpected docker command: ${args.join(" ")}`);
	}
	await save(registryPath, registry);
};

/** Describe an object of the repository in the working directory, which has the tags of GitHub. */
const gitObject = async (name: string) => {
	const verify = Bun.spawnSync([
		"git",
		"rev-parse",
		"--verify",
		"--quiet",
		name,
	]);
	if (verify.exitCode !== 0) {
		fail("Not Found (HTTP 404)");
	}
	const sha = verify.stdout.toString().trim();
	const type = Bun.spawnSync(["git", "cat-file", "-t", sha])
		.stdout.toString()
		.trim();
	return { sha, type };
};

/** Act on the GitHub releases and on the tags of the repository in the working directory. */
const gh = async (state: string, args: Array<string>) => {
	const releasesPath = path.join(state, "github.json");
	const releases = await load<Record<string, GithubRelease>>(releasesPath, {});
	if (args[0] === "api") {
		const endpoint = args[1]!;
		if (endpoint.includes("/git/ref/tags/")) {
			const tag = endpoint.split("/git/ref/tags/")[1]!;
			console.log(
				JSON.stringify({ object: await gitObject(`refs/tags/${tag}`) }),
			);
			return;
		}
		if (endpoint.includes("/git/tags/")) {
			const sha = endpoint.split("/git/tags/")[1]!;
			const content = Bun.spawnSync([
				"git",
				"cat-file",
				"tag",
				sha,
			]).stdout.toString();
			const target = content.split("\n")[0]!.replace(/^object /, "");
			console.log(JSON.stringify({ object: await gitObject(target) }));
			return;
		}
		if (endpoint.startsWith("repos/tangramdotdev/tangram/releases/")) {
			const identifier = Number.parseInt(endpoint.split("/")[4]!, 10);
			const release = Object.values(releases).find(
				(release) => release.databaseId === identifier,
			);
			if (release === undefined) {
				fail(`not found: ${endpoint}`);
			}
			const assets = Object.entries(release!.assets)
				.sort(([a], [b]) => (a < b ? -1 : 1))
				.map(([name, asset]) => ({ name, ...asset }));
			console.log(JSON.stringify([assets]));
			return;
		}
		fail(`not found: ${endpoint}`);
	}
	const action = args[1];
	const tag = args[2]!;
	if (args[0] !== "release") {
		fail(`unexpected gh command: ${args.join(" ")}`);
	}
	if (action === "view") {
		const release = releases[tag];
		if (release === undefined) {
			fail("release not found");
		}
		const { databaseId, isDraft, isPrerelease } = release!;
		console.log(JSON.stringify({ databaseId, isDraft, isPrerelease }));
		return;
	}
	if (action === "create") {
		releases[tag] = {
			assets: {},
			databaseId: Object.keys(releases).length + 1,
			isDraft: args.includes("--draft"),
			isPrerelease: false,
			notes: await Bun.stdin.text(),
		};
	} else if (action === "upload") {
		const release = releases[tag]!;
		const files = args.slice(3, args.indexOf("--repo"));
		const directory = path.join(state, "assets", tag);
		await fs.mkdir(directory, { recursive: true });
		for (const file of files) {
			const name = path.basename(file);
			await fs.copyFile(file, path.join(directory, name));
			release.assets[name] = {
				digest: `sha256:${await sha256File(file)}`,
				state: "uploaded",
			};
		}
	} else if (action === "edit") {
		const release = releases[tag]!;
		release.isDraft = release.isDraft && !args.includes("--draft=false");
		release.isPrerelease =
			release.isPrerelease && !args.includes("--prerelease=false");
		if (args.includes("--notes-file")) {
			release.notes = await Bun.stdin.text();
		}
	} else {
		fail(`unexpected gh command: ${args.join(" ")}`);
	}
	await save(releasesPath, releases);
};

if (import.meta.main) {
	await main(process.argv.slice(2));
}
