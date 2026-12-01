import * as fs from "node:fs/promises";
import * as os from "node:os";
import * as path from "node:path";
import * as file from "./file.ts";
import * as process_ from "./process.ts";
import * as source from "./source.ts";
import * as sparkle from "./sparkle.ts";
import * as stage from "./stage.ts";
import {
	architectures,
	debArchitecture,
	gnuArchitectures,
	isDarwin,
	isGnu,
	isMusl,
	isTarget,
	muslArchitectures,
	stableVersion,
	type Target,
	tarballName,
	architecture as targetArchitecture,
} from "./target.ts";
import { info } from "./task.ts";
import * as tg from "./tg.ts";

/** A file of the release that a publish uploads, and its checksum. */
export type Upload = {
	file: string;
	sha256: string;
};

/** What a target of a release publishes, which the release's record keeps: the checksums of its GitHub assets and packages, and the tag of its container image. */
export type TargetRecord = {
	assets: Record<string, string>;
	image?: string;
	packages: Record<string, string>;
};

/** The macOS update of a release, its build number and its Sparkle appcast. */
export type MacosUpdate = {
	appcast: Upload;
	build: number;
};

/** The manifest of a signed packaging, in release/manifest.json, which describes everything that publishing it uploads. */
export type Manifest = {
	assets: Record<string, string>;
	aur: Record<string, string>;
	commit: string;
	heads: Record<string, Upload>;
	images: Record<string, Upload>;
	immutable: Record<string, Upload>;
	indexes: Record<string, Upload>;
	macos: MacosUpdate | null;
	packages: Record<string, Upload>;
	published: Record<string, TargetRecord>;
	records: Record<string, TargetRecord>;
	targets: Array<Target>;
	version: string;
};

/** The record of a published release, at stable/releases/<version>.json in the package bucket, with the commit that it was published from and what each of its targets published. */
export type ReleaseRecord = {
	commit: string;
	targets: Record<string, TargetRecord>;
	version: string;
};

const release = "release";
const aurRemote = "ssh://aur@aur.archlinux.org/tangramdotdev-bin.git";
const aurFiles = [
	".SRCINFO",
	"LICENSE",
	"PKGBUILD",
	"config.json",
	"tangram.install",
	"tangram.service",
	"tangram.sysusers",
];
const githubRepository = "tangramdotdev/tangram";
const imageRepository = "ghcr.io/tangramdotdev/tangram";
const homebrewFormula = "repos/tangramdotdev/homebrew-tap/contents/tangram.rb";
const packageBucket = "pkgs-tangram-dev";
const r2Limit = 300 * 1024 * 1024;
const homebrewAssets = architectures.flatMap((architecture) =>
	["darwin", "linux-gnu"].map(
		(platform) => `tangram_${architecture}-${platform}.tar.gz`,
	),
);
const macosApp = "Tangram.dmg";
const macosAppcast = `${sparkle.macosPrefix}/${sparkle.appcastName}`;
const publishedName = "published.json";
const recordName = "record.json";
const manifestPath = path.join(release, "manifest.json");
const packagePath =
	/^(apt|rpm|apk\/(aarch64|x86_64))\/[A-Za-z0-9._~+-]+\.(deb|rpm|apk)$/;

/** Check, before any work starts, that publishing the version from the source revision can add to the release's record and that the version's tag points at the source revision. */
export const check = async (version: string) => {
	checkVersion(version);
	const commit = await source.revision();
	await publishedRecord(version, commit);
	await checkTag(`v${version}`, commit);
};

/** Download the GNU Linux packages that other runs published for the release, which the repository metadata covers, and record what the other runs published in release/published.json. */
export const fetch = async (version: string, targets: Array<Target>) => {
	checkVersion(version);
	const commit = await stagedCommit(targets);
	const others = otherTargets(await publishedRecord(version, commit), targets);
	if (targets.some(isGnu)) {
		for (const entry of Object.values(gnuTargets(others))) {
			for (const [name, digest] of Object.entries(entry.packages)) {
				await downloadPackage(name, digest);
			}
		}
	}
	await file.atomicWrite(
		path.join(release, publishedName),
		file.sortedJson(others),
	);
};

/** Write the manifest of a signed packaging of the targets. */
export const manifest = async (version: string, targets: Array<Target>) => {
	checkVersion(version);
	const published = JSON.parse(
		await Bun.file(path.join(release, publishedName)).text(),
	) as Record<string, TargetRecord>;
	const manifest = await releaseManifest(version, targets, published);
	await file.atomicWrite(
		manifestPath,
		`${JSON.stringify(manifest, null, 2)}\n`,
	);
};

/** Publish the targets of the signed package manifest, record them with the release, and update the indexes over every target that the release has published. */
export const publish = async (version: string, targets: Array<Target>) => {
	// Check the manifest against the files in release/.
	checkVersion(version);
	if (!(await file.isFile(manifestPath))) {
		throw new Error("release/manifest.json is missing; run signed packaging");
	}
	const prepared = JSON.parse(
		await Bun.file(manifestPath).text(),
	) as Partial<Manifest>;
	if (prepared.version !== version) {
		throw new Error("publish version must match the signed package manifest");
	}
	const packagedTargets = prepared.targets ?? [];
	if (!packagedTargets.every(isTarget)) {
		throw new Error("expected one or more supported release targets");
	}
	if (
		targets.length > 0 &&
		!file.jsonEqual([...targets].sort(), prepared.targets ?? [])
	) {
		throw new Error("publish targets must match the signed package manifest");
	}
	const manifest = await releaseManifest(
		version,
		packagedTargets,
		prepared.published ?? {},
	);
	if (!file.jsonEqual(manifest, prepared)) {
		throw new Error("release files or version changed after signed packaging");
	}

	// Check the record and the tag against the commit of the staged targets.
	const record = await publishedRecord(version, manifest.commit);
	await checkTag(`v${version}`, manifest.commit);

	// Merge the targets of other runs, whose GNU Linux packages the metadata covers.
	const others = otherTargets(record, packagedTargets);
	const covered = gnuTargets(manifest.published);
	if (
		Object.keys(gnuTargets(manifest.records)).length > 0 &&
		!file.jsonEqual(gnuTargets(others), covered)
	) {
		throw new Error(
			`other runs published GNU Linux packages of release ${version} after packaging; package again`,
		);
	}
	const merged = mergeTargets(others, manifest.records);
	const assets: Record<string, string> = {};
	for (const entry of Object.values(merged)) {
		Object.assign(assets, entry.assets);
	}

	// Publish this run's targets, and record them with the release.
	const macos = manifest.macos;
	if (macos !== null) {
		await checkMacosUpdate(macos);
	}
	const pending = await pendingObjects(manifest.immutable, { immutable: true });
	await publishGithub(manifest, merged, assets);
	await uploadObjects(pending, { verify: true });
	await publishCachedObjects(manifest.packages);
	await pushImages(manifest.images);
	const releaseRecord: ReleaseRecord = {
		commit: manifest.commit,
		targets: merged,
		version,
	};
	await file.atomicWrite(
		path.join(release, recordName),
		file.sortedJson(releaseRecord),
	);
	await publishCachedObjects({
		[recordKey(version)]: {
			file: recordName,
			sha256: await sha256Release(recordName),
		},
	});

	// Update the indexes over every published target.
	await publishCachedObjects(manifest.indexes);
	await publishCachedObjects(manifest.heads);
	if (Object.keys(manifest.images).length > 0) {
		await publishImageIndex(version, merged);
	}
	if (homebrewAssets.every((name) => name in assets)) {
		await updateHomebrew({ ...manifest, assets });
	}
	if (Object.keys(manifest.aur).length > 0) {
		await updateAur(manifest, assets);
	}
	if (macos !== null) {
		await checkMacosUpdate(macos);
		await publishCachedObjects({ [macosAppcast]: macos.appcast });
	}
};

/** Update the version, and the URL and checksum of each archive, of the Homebrew formula. */
export const homebrewFormulaText = (
	formula: string,
	manifest: Pick<Manifest, "assets" | "version">,
) => {
	const version = manifest.version;
	let count = 0;
	formula = formula.replace(
		/^([ \t]*version ")[^"\n]+(")$/gm,
		(_, start: string, end: string) => {
			count++;
			return `${start}${version}${end}`;
		},
	);
	if (count !== 1) {
		throw new Error("expected one version in the Homebrew formula");
	}
	for (const architecture of architectures) {
		for (const platform of ["darwin", "linux-gnu"]) {
			const filename = `tangram_${architecture}-${platform}.tar.gz`;
			// The canary formula used the Linux triple without a libc suffix.
			const legacy = filename.replace("-linux-gnu", "-linux");
			const names = [...new Set([filename, legacy])]
				.map(escapeRegExp)
				.join("|");
			const urlLine = new RegExp(
				`(^[ \\t]*url ")[^"\\n]+/(?:${names})("\\n[ \\t]+sha256 ")[^"]*(")`,
				"gm",
			);
			const url = `https://github.com/${githubRepository}/releases/download/v${version}/${filename}`;
			const checksum = manifest.assets[filename];
			let count = 0;
			formula = formula.replace(
				urlLine,
				(_, start: string, middle: string, end: string) => {
					count++;
					return `${start}${url}${middle}${checksum}${end}`;
				},
			);
			if (count !== 1) {
				throw new Error(
					`expected one Homebrew URL and checksum for ${filename}`,
				);
			}
		}
	}
	return formula;
};

/** Read the one update of a Sparkle appcast, and check its feed signature. */
export const appcastItem = (data: string) => {
	if (
		!/<!-- sparkle-signatures:\s+edSignature: [A-Za-z0-9+/]{86}==/.test(data)
	) {
		throw new Error("the Sparkle appcast is missing its feed signature");
	}
	const channels = [
		...data.matchAll(/<channel(?:\s[^>]*)?>([\s\S]*?)<\/channel>/g),
	];
	const items =
		channels.length === 1
			? [...channels[0]![1]!.matchAll(/<item(?:\s[^>]*)?>([\s\S]*?)<\/item>/g)]
			: [];
	if (items.length !== 1) {
		throw new Error("expected one update in the Sparkle appcast");
	}
	const item = items[0]![1]!;
	const build = elementText(item, "sparkle:version") ?? "";
	if (!sparkle.buildNumber.test(build)) {
		throw new Error("invalid build number in the Sparkle appcast");
	}
	const enclosure = /<enclosure\b([^>]*?)\/?>/.exec(item)?.[1];
	const update = {
		build: Number.parseInt(build, 10),
		enclosure:
			enclosure === undefined
				? undefined
				: {
						edSignature: attribute(enclosure, "sparkle:edSignature"),
						length: attribute(enclosure, "length"),
						url: attribute(enclosure, "url"),
					},
		shortVersionString: elementText(item, "sparkle:shortVersionString"),
	};

	return update;
};

/** Describe what the targets of this run publish, as the manifest of a signed packaging. */
const releaseManifest = async (
	version: string,
	targets: Array<Target>,
	published: Record<string, TargetRecord>,
): Promise<Manifest> => {
	if (targets.length === 0) {
		throw new Error("expected one or more supported release targets");
	}
	const commit = await stagedCommit(targets);
	const checksums = new Map<string, string>();
	const checksum = async (name: string) => {
		let digest = checksums.get(name);
		if (digest === undefined) {
			digest = await sha256Release(name);
			checksums.set(name, digest);
		}
		return digest;
	};
	const sorted = [...targets].sort();
	const assets: Record<string, string> = {};
	for (const target of sorted) {
		for (const name of targetAssets(target)) {
			assets[name] = await checksum(name);
		}
	}

	// Build the upload plan for the repositories included in this package run.
	const packages: Record<string, Upload> = {};
	const immutable: Record<string, Upload> = {};
	const indexes: Record<string, Upload> = {};
	const heads: Record<string, Upload> = {};
	const images: Record<string, Upload> = {};
	const records: Record<string, TargetRecord> = {};
	const add = async (
		group: Record<string, Upload>,
		name: string,
		key?: string,
	) => {
		const digest = await checksum(name);
		const source = path.join(release, name);
		if ((await fs.stat(source)).size > r2Limit) {
			throw new Error(`${source} exceeds the cf R2 upload limit`);
		}
		group[`stable/${key ?? name}`] = { file: name, sha256: digest };
	};
	const gnu = gnuArchitectures(targets);
	const musl = muslArchitectures(targets);

	// Describe what each target of this run publishes, which the release's record keeps.
	for (const target of sorted) {
		const arch = targetArchitecture(target);
		const record: TargetRecord = { assets: {}, packages: {} };
		for (const name of targetAssets(target)) {
			record.assets[name] = assets[name]!;
		}
		let files: Array<string> = [];
		if (isGnu(target)) {
			const deb = debArchitecture(arch);
			files = [
				`apt/tangram_${version}_${deb}.deb`,
				`rpm/tangram-${version}-1.${arch}.rpm`,
			];
			const image = `image/tangram_${version}_${deb}.tar`;
			record.image = `${imageRepository}:${version}-${deb}`;
			images[record.image] = { file: image, sha256: await checksum(image) };
		} else if (isMusl(target)) {
			files = [`apk/${arch}/tangramdotdev-${version}-r0.apk`];
		}
		for (const name of files) {
			await add(packages, name);
		}
		for (const name of files) {
			record.packages[name] = await checksum(name);
		}
		records[target] = record;
	}

	// Plan the repository metadata.
	for (const arch of musl) {
		await add(heads, `apk/${arch}/APKINDEX.tar.gz`);
	}
	if (musl.length > 0) {
		await add(indexes, "apk/tangram-apk.rsa.pub");
	}
	if (gnu.length > 0) {
		for (const name of ["Packages", "Packages.gz"]) {
			const indexPath = `apt/${name}`;
			await add(indexes, indexPath);
			for (const algorithm of ["sha256", "sha512"]) {
				const digest = await file.sha256File(
					path.join(release, indexPath),
					algorithm,
				);
				await add(
					immutable,
					indexPath,
					`apt/by-hash/${algorithm.toUpperCase()}/${digest}`,
				);
			}
		}
		await add(indexes, "apt/Release");
		await add(indexes, "apt/tangram-apt.asc");
		await add(indexes, "rpm/RPM-GPG-KEY-tangram");
		for (const name of await rpmMetadata()) {
			await add(immutable, name);
		}
		await add(heads, "rpm/repodata/repomd.xml.asc");
		await add(heads, "rpm/repodata/repomd.xml");
		await add(heads, "apt/Release.gpg");
		await add(heads, "apt/InRelease");
	}
	const aur: Record<string, string> = {};
	if (gnu.length > 0) {
		for (const name of aurFiles) {
			aur[name] = await checksum(`aur/${name}`);
		}
	}
	let macos: MacosUpdate | null = null;
	if (macosApp in assets) {
		const appcast = await Bun.file(
			path.join(release, sparkle.appcastName),
		).text();
		const item = appcastItem(appcast);
		const key = `${sparkle.macosPrefix}/builds/${item.build}/${macosApp}`;
		const size = (await fs.stat(path.join(release, macosApp))).size;
		if (
			item.shortVersionString !== version ||
			item.enclosure === undefined ||
			item.enclosure.url !== objectUrl(key) ||
			item.enclosure.length !== String(size) ||
			!item.enclosure.edSignature
		) {
			throw new Error("the Sparkle appcast does not match the macOS release");
		}
		await add(immutable, macosApp, key.replace(/^stable\//, ""));
		macos = {
			appcast: {
				file: sparkle.appcastName,
				sha256: await checksum(sparkle.appcastName),
			},
			build: item.build,
		};
	}

	return {
		assets,
		aur,
		commit,
		heads,
		images,
		immutable,
		indexes,
		macos,
		packages,
		published,
		records,
		targets: sorted,
		version,
	};
};

const checkVersion = (version: string) => {
	if (!stableVersion.test(version)) {
		throw new Error("expected a numeric release version");
	}
};

const targetAssets = (target: Target) =>
	isDarwin(target) ? [tarballName(target), macosApp] : [tarballName(target)];

/** Get the one source commit that the staged targets were compiled from. */
const stagedCommit = async (targets: Array<Target>) => {
	const commits = new Set<unknown>();
	for (const target of targets) {
		commits.add((await stage.read(stage.directory, target)).commit);
	}
	const [commit] = [...commits];
	if (commits.size !== 1 || typeof commit !== "string") {
		throw new Error("expected the staged targets to share one source commit");
	}
	return commit;
};

const recordKey = (version: string) => `stable/releases/${version}.json`;

/** Read the record of what earlier runs published, and check its commit. */
const publishedRecord = async (version: string, commit: string) => {
	const response = await publicResponse(recordKey(version), nonce());
	if (response === undefined) {
		return undefined;
	}
	const record = (await response.json()) as Partial<ReleaseRecord>;
	if (
		record.version !== version ||
		record.targets === null ||
		typeof record.targets !== "object" ||
		Array.isArray(record.targets)
	) {
		throw new Error(`the record of release ${version} is invalid`);
	}
	if (record.commit !== commit) {
		throw new Error(
			`release ${version} was published from commit ${record.commit}, so this run from ${commit} cannot add to it`,
		);
	}
	return record as ReleaseRecord;
};

const otherTargets = (
	record: ReleaseRecord | undefined,
	targets: Array<Target>,
) => {
	if (record === undefined) {
		return {};
	}
	const others: Record<string, TargetRecord> = {};
	for (const [target, entry] of sortedEntries(record.targets)) {
		if (!targets.some((selected) => selected === target)) {
			others[target] = entry;
		}
	}
	return others;
};

const gnuTargets = (entries: Record<string, TargetRecord>) =>
	Object.fromEntries(
		Object.entries(entries).filter(([target]) => target.endsWith("-linux-gnu")),
	);

/** Merge the targets of other runs with this run's, giving each asset of this run, such as the macOS app, to this run's targets. */
const mergeTargets = (
	others: Record<string, TargetRecord>,
	records: Record<string, TargetRecord>,
) => {
	const names = new Set(
		Object.values(records).flatMap((record) => Object.keys(record.assets)),
	);
	const merged: Record<string, TargetRecord> = {};
	for (const [target, entry] of Object.entries(others)) {
		merged[target] = {
			...entry,
			assets: Object.fromEntries(
				Object.entries(entry.assets).filter(([name]) => !names.has(name)),
			),
		};
	}
	Object.assign(merged, records);

	return Object.fromEntries(sortedEntries(merged));
};

const downloadPackage = async (name: string, digest: string) => {
	if (!packagePath.test(name)) {
		throw new Error(`unexpected published package path: ${name}`);
	}
	const key = `stable/${name}`;
	const response = await publicResponse(key, nonce());
	if (response === undefined) {
		throw new Error(`the published package is missing: ${key}`);
	}
	const data = new Uint8Array(await response.arrayBuffer());
	if (file.sha256(data) !== digest) {
		throw new Error(`the published package does not match its record: ${key}`);
	}
	const destination = path.join(release, name);
	await fs.mkdir(path.dirname(destination), { recursive: true });
	await file.atomicWrite(destination, data);
};

/** Get the paths of the rpm metadata that repomd.xml references. */
const rpmMetadata = async () => {
	const xml = await Bun.file(
		path.join(release, "rpm/repodata/repomd.xml"),
	).text();
	const hrefs = [
		...xml.matchAll(
			/<(?:[\w.-]+:)?data\b[^>]*>[\s\S]*?<(?:[\w.-]+:)?location\b([^>]*?)\/?>/g,
		),
	].map((match) => attribute(match[1]!, "href") ?? "");
	if (hrefs.length === 0) {
		throw new Error("repomd.xml references no RPM metadata");
	}
	return hrefs.map((href) => {
		if (!/^repodata\/[0-9a-f]{64}-[a-zA-Z0-9._-]+$/.test(href)) {
			throw new Error(`unexpected RPM metadata path: ${href}`);
		}
		return `rpm/${href}`;
	});
};

type GithubRelease = {
	databaseId: number;
	isDraft: boolean;
	isPrerelease: boolean;
};

type GithubAsset = {
	digest?: string;
	name: string;
	state?: string;
};

const githubRelease = async (tag: string) => {
	const output = await process_.run(
		[
			"gh",
			"release",
			"view",
			tag,
			"--repo",
			githubRepository,
			"--json",
			"databaseId,isDraft,isPrerelease",
		],
		{ check: false, stderr: "capture" },
	);
	if (output.exitCode === 0) {
		return JSON.parse(output.stdout) as GithubRelease;
	}
	if (output.stderr.trim() === "release not found") {
		return undefined;
	}
	throw new Error(
		output.stderr.trim() || "could not look up the GitHub release",
	);
};

/** Check that the tag points at the commit that the release is compiled from, peeling an annotated tag to its commit. */
const checkTag = async (tag: string, commit: string) => {
	const response = await process_.run(
		["gh", "api", `repos/${githubRepository}/git/ref/tags/${tag}`],
		{ check: false, stderr: "capture" },
	);
	if (response.exitCode !== 0) {
		throw new Error(
			`publishing requires the GitHub tag ${tag}, which could not be found: ${response.stderr.trim() || "gh api failed"}; push the tag, or pass --stage compile --stage package for a local build`,
		);
	}
	type GitObject = { sha: string; type: string };
	let target = (JSON.parse(response.stdout) as { object: GitObject }).object;
	if (target.type === "tag") {
		const output = await process_.text([
			"gh",
			"api",
			`repos/${githubRepository}/git/tags/${target.sha}`,
		]);
		target = (JSON.parse(output) as { object: GitObject }).object;
	}
	if (target.type !== "commit") {
		throw new Error(`the GitHub tag ${tag} does not point at a commit`);
	}
	if (target.sha !== commit) {
		throw new Error(
			`the GitHub tag ${tag} points at commit ${target.sha}, so this run from ${commit} cannot publish it`,
		);
	}
};

const githubAssets = async (release: GithubRelease) => {
	const endpoint = `repos/${githubRepository}/releases/${release.databaseId}/assets?per_page=100`;
	const output = await process_.text([
		"gh",
		"api",
		endpoint,
		"--paginate",
		"--slurp",
	]);
	const pages = JSON.parse(output) as Array<Array<GithubAsset>>;
	const assets = new Map<string, GithubAsset>();
	for (const page of pages) {
		for (const asset of page) {
			assets.set(asset.name, asset);
		}
	}
	return assets;
};

/** Create or update the GitHub release, upload this run's assets, verify every asset that the release has published, and publish the release with notes that list every published target. */
const publishGithub = async (
	manifest: Manifest,
	targets: Record<string, TargetRecord>,
	assets: Record<string, string>,
) => {
	const tag = `v${manifest.version}`;
	const downloads = Object.keys(targets);
	if (macosApp in assets) {
		downloads.push("Tangram.app disk image");
	}
	const notes =
		process.env.TANGRAM_RELEASE_NOTES ||
		`Downloads\n\n${downloads.map((name) => `- ${name}`).join("\n")}`;
	let githubRelease_ = await githubRelease(tag);
	if (githubRelease_ === undefined) {
		await process_.exec(
			[
				"gh",
				"release",
				"create",
				tag,
				"--repo",
				githubRepository,
				"--verify-tag",
				"--draft",
				"--title",
				tag,
				"--notes-file",
				"-",
			],
			{ stdin: notes },
		);
		githubRelease_ = await githubRelease(tag);
		if (githubRelease_ === undefined) {
			throw new Error(`could not find the newly created GitHub release ${tag}`);
		}
	}

	// Upload this run's assets, and verify every asset that the release has published.
	let uploaded = await githubAssets(githubRelease_);
	const pending = Object.entries(manifest.assets)
		.filter(
			([name, digest]) => uploaded.get(name)?.digest !== `sha256:${digest}`,
		)
		.map(([name]) => path.join(release, name));
	if (pending.length > 0) {
		await process_.exec([
			"gh",
			"release",
			"upload",
			tag,
			...pending,
			"--repo",
			githubRepository,
			"--clobber",
		]);
	}
	uploaded = await githubAssets(githubRelease_);
	for (const [name, digest] of Object.entries(assets)) {
		const asset = uploaded.get(name);
		if (asset?.state !== "uploaded" || asset.digest !== `sha256:${digest}`) {
			throw new Error(`could not verify the GitHub asset ${tag}/${name}`);
		}
	}

	// Publish the release with notes that list every published target.
	await process_.exec(
		[
			"gh",
			"release",
			"edit",
			tag,
			"--repo",
			githubRepository,
			"--draft=false",
			"--prerelease=false",
			"--latest",
			"--notes-file",
			"-",
		],
		{ stdin: notes },
	);
};

/** Get the public URL of an object in the package bucket. */
const objectUrl = (key: string) =>
	`${sparkle.packageHost}/${key.replace(/[^A-Za-z0-9_.~/-]/g, (character) =>
		[...new TextEncoder().encode(character)]
			.map((byte) => `%${byte.toString(16).toUpperCase().padStart(2, "0")}`)
			.join(""),
	)}`;

const nonce = () => crypto.randomUUID().replaceAll("-", "");

/** The time in milliseconds without data after which a fetch from the package bucket is abandoned. */
const idleTimeout = 30_000;

/** Fetch an object of the package bucket, bypassing the cache with a nonce if one is given, or get undefined if it does not exist. */
const publicResponse = async (key: string, nonce?: string) => {
	let url = objectUrl(key);
	if (nonce !== undefined) {
		url += `?publish=${nonce}`;
	}
	// Abort the request when no data arrives for the idle time, which a slow download of a large object does not exceed.
	const controller = new AbortController();
	const abort = () => controller.abort(new Error(`timed out fetching ${url}`));
	let timer = setTimeout(abort, idleTimeout);
	const touch = () => {
		clearTimeout(timer);
		timer = setTimeout(abort, idleTimeout);
	};
	let response;
	try {
		response = await globalThis.fetch(url, {
			headers: {
				"Accept-Encoding": "identity",
				"User-Agent": "Tangram-Release/1.0",
			},
			signal: controller.signal,
		});
	} catch (error) {
		clearTimeout(timer);
		throw error;
	}
	if (response.status === 404 || !response.ok || response.body === null) {
		clearTimeout(timer);
		if (response.status === 404) {
			return undefined;
		}
		if (!response.ok) {
			throw new Error(
				`failed to fetch ${url}: HTTP ${response.status} ${response.statusText}`,
			);
		}
		return response;
	}

	// Restart the idle time whenever a chunk of the body arrives.
	const body = response.body.pipeThrough(
		new TransformStream<Uint8Array, Uint8Array>({
			flush: () => clearTimeout(timer),
			transform: (chunk, transformController) => {
				touch();
				transformController.enqueue(chunk);
			},
		}),
	);
	const output = new Response(body, {
		headers: response.headers,
		status: response.status,
		statusText: response.statusText,
	});

	return output;
};

const publicChecksum = async (key: string, nonce?: string) => {
	const response = await publicResponse(key, nonce);
	if (response === undefined) {
		return undefined;
	}
	return file.sha256(new Uint8Array(await response.arrayBuffer()));
};

/** Refuse to replace the stable Sparkle feed with an older or equal build than it publishes, unless it already publishes this update. */
const checkMacosUpdate = async (update: MacosUpdate) => {
	const response = await publicResponse(macosAppcast, nonce());
	if (response === undefined) {
		return;
	}
	const current = new Uint8Array(await response.arrayBuffer());
	const { build } = appcastItem(new TextDecoder().decode(current));
	if (build >= update.build && file.sha256(current) !== update.appcast.sha256) {
		throw new Error(`the stable Sparkle feed already publishes build ${build}`);
	}
};

const contentType = (name: string) => {
	if (name.endsWith(".gz")) {
		return "application/gzip";
	}
	if (name.endsWith(".asc")) {
		return "application/pgp-signature";
	}
	if (name.endsWith(".xml")) {
		return "application/xml";
	}
	if (name.endsWith(".json")) {
		return "application/json";
	}
	if (name.endsWith(".dmg")) {
		return "application/x-apple-diskimage";
	}
	return "application/octet-stream";
};

/** Get the objects whose public contents differ from the release's, refusing to replace an immutable object. */
const pendingObjects = async (
	objects: Record<string, Upload>,
	options: { immutable: boolean } = { immutable: false },
) => {
	const pending: Record<string, Upload> = {};
	for (const [key, entry] of Object.entries(objects)) {
		const current = await publicChecksum(key, nonce());
		if (current === entry.sha256) {
			continue;
		}
		if (options.immutable && current !== undefined) {
			throw new Error(
				`existing R2 object differs from the packaged release: ${key}`,
			);
		}
		pending[key] = entry;
	}
	return pending;
};

const uploadObjects = async (
	objects: Record<string, Upload>,
	options: { verify: boolean } = { verify: false },
) => {
	for (const [key, entry] of Object.entries(objects)) {
		const source = path.join(release, entry.file);
		await process_.exec([
			"cf",
			"r2",
			"objects",
			"put",
			key,
			"--bucket-name",
			packageBucket,
			"--file",
			source,
			"--content-type",
			contentType(path.basename(source)),
		]);
		if (
			options.verify &&
			(await publicChecksum(key, nonce())) !== entry.sha256
		) {
			throw new Error(`could not verify the uploaded R2 object: ${key}`);
		}
	}
};

/** Upload the objects that changed, purge them from the cache, and verify what the cache serves. */
const publishCachedObjects = async (objects: Record<string, Upload>) => {
	if (Object.keys(objects).length === 0) {
		return;
	}
	await uploadObjects(await pendingObjects(objects));
	await process_.exec([
		"cf",
		"cache",
		"purge",
		"--zone",
		"tangram.dev",
		"--force",
		"--body",
		JSON.stringify({ files: Object.keys(objects).map(objectUrl) }),
	]);
	for (const [key, entry] of Object.entries(objects)) {
		if ((await publicChecksum(key)) !== entry.sha256) {
			throw new Error(`could not verify the repository file: ${key}`);
		}
	}
};

const pushImages = async (images: Record<string, Upload>) => {
	for (const [tag, entry] of Object.entries(images)) {
		const image = path.join(release, entry.file);
		if ((await sha256Release(entry.file)) !== entry.sha256) {
			throw new Error(`the container image changed after packaging: ${image}`);
		}
		await process_.exec(["docker", "load", "--input", image]);
		await process_.exec(["docker", "push", tag]);
	}
};

const publishImageIndex = async (
	version: string,
	targets: Record<string, TargetRecord>,
) => {
	const tags = Object.values(targets)
		.flatMap((entry) => (entry.image === undefined ? [] : [entry.image]))
		.sort();
	await process_.exec([
		"docker",
		"buildx",
		"imagetools",
		"create",
		"--tag",
		`${imageRepository}:${version}`,
		"--tag",
		`${imageRepository}:latest`,
		...tags,
	]);
	info(`published the container image of Tangram ${version}`);
};

const updateHomebrew = async (manifest: Manifest) => {
	const response = await process_.text([
		"gh",
		"api",
		`${homebrewFormula}?ref=main`,
	]);
	const current = JSON.parse(response) as { content: string; sha: string };
	const formula = Buffer.from(current.content, "base64").toString();
	const updated = homebrewFormulaText(formula, manifest);
	if (updated === formula) {
		return;
	}
	const body = {
		branch: "main",
		content: Buffer.from(updated).toString("base64"),
		message: `release tangram ${manifest.version}`,
		sha: current.sha,
	};
	await process_.run(
		["gh", "api", "--method", "PUT", homebrewFormula, "--input", "-"],
		{ stdin: JSON.stringify(body), stdout: "ignore" },
	);
	info(`updated the Homebrew tap for Tangram ${manifest.version}`);
};

/** Write the AUR recipe and its source information in the sandboxed packaging build. */
const writeRecipe = async (
	directory: string,
	version: string,
	archives: Record<string, string>,
) => {
	const temporary = await fs.mkdtemp(path.join(os.tmpdir(), "tangram-aur-"));
	try {
		const output = path.join(temporary, "aur");
		await tg.buildCheckout(source.builds, "aur", { archives, version }, output);
		for (const name of ["PKGBUILD", ".SRCINFO"]) {
			await file.atomicWrite(
				path.join(directory, name),
				await Bun.file(path.join(output, name)).bytes(),
			);
		}
	} finally {
		await file.remove(temporary);
	}
};

/** Commit the AUR package of the release, extending its recipe with the GNU Linux archives of other runs, and push it. */
const updateAur = async (
	manifest: Manifest,
	assets: Record<string, string>,
) => {
	const env = {
		GIT_SSH_COMMAND:
			process.env.GIT_SSH_COMMAND ??
			"ssh -o BatchMode=yes -o ConnectTimeout=10",
		GIT_TERMINAL_PROMPT: "0",
	};
	const version = manifest.version;
	const archives: Record<string, string> = {};
	for (const arch of architectures) {
		const asset = `tangram_${arch}-linux-gnu.tar.gz`;
		if (asset in assets) {
			archives[arch] = assets[asset]!;
		}
	}
	const extendRecipe = Object.keys(archives).some(
		(arch) =>
			!manifest.targets.some((target) => target === `${arch}-linux-gnu`),
	);
	const checkout = await fs.mkdtemp(path.join(os.tmpdir(), "tangram-aur-"));
	try {
		const git = (args: Array<string>, check = true) =>
			process_.run(["git", ...args], {
				check,
				cwd: checkout,
				env,
				stdout: "forward",
				timeout: 120_000,
			});
		await git([
			"-c",
			"init.defaultBranch=master",
			"clone",
			"--no-tags",
			aurRemote,
			".",
		]);
		for (const [name, digest] of Object.entries(manifest.aur)) {
			const data = await Bun.file(path.join(release, "aur", name)).bytes();
			if (file.sha256(data) !== digest) {
				throw new Error(`AUR release file changed after packaging: ${name}`);
			}
			await file.atomicWrite(path.join(checkout, name), data);
		}
		if (extendRecipe) {
			await writeRecipe(checkout, version, archives);
		}
		await git(["add", "--", ...aurFiles]);
		const status = await git(["diff", "--cached", "--quiet", "--"], false);
		if (status.exitCode === 0) {
			return;
		}
		if (status.exitCode !== 1) {
			throw new Error(`git diff failed with exit code ${status.exitCode}`);
		}
		await git(["commit", "-m", `release tangram ${version}`]);
		await git(["push", "origin", "HEAD:refs/heads/master"]);
	} finally {
		await file.remove(checkout);
	}
	info(`updated the AUR package for Tangram ${version}`);
};

const sha256Release = async (name: string) => {
	const releasePath = path.join(release, name);
	const stat = await fs.lstat(releasePath).catch(() => undefined);
	if (stat === undefined || !stat.isFile() || stat.size === 0) {
		throw new Error(`expected a nonempty release file at ${releasePath}`);
	}
	return file.sha256File(releasePath);
};

const sortedEntries = <T>(record: Record<string, T>) =>
	Object.entries(record).sort(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0));

const escapeRegExp = (text: string) =>
	text.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");

/** Get the text of the first element with a name in an XML fragment. */
const elementText = (xml: string, name: string) => {
	const match = new RegExp(
		`<${escapeRegExp(name)}(?:\\s[^>]*)?>([\\s\\S]*?)</${escapeRegExp(name)}>`,
	).exec(xml);
	return match === null ? undefined : decodeEntities(match[1]!);
};

/** Get the value of an attribute in the attributes of an XML start tag. */
const attribute = (attributes: string, name: string) => {
	const match = new RegExp(
		`(?:^|\\s)${escapeRegExp(name)}\\s*=\\s*(?:"([^"]*)"|'([^']*)')`,
	).exec(attributes);
	return match === null ? undefined : decodeEntities(match[1] ?? match[2]!);
};

const decodeEntities = (text: string) =>
	text.replace(
		/&(#x[0-9a-fA-F]+|#[0-9]+|amp|apos|gt|lt|quot);/g,
		(_, entity: string) => {
			switch (entity) {
				case "amp":
					return "&";
				case "apos":
					return "'";
				case "gt":
					return ">";
				case "lt":
					return "<";
				case "quot":
					return '"';
				default:
					return String.fromCodePoint(
						entity.startsWith("#x")
							? Number.parseInt(entity.slice(2), 16)
							: Number.parseInt(entity.slice(1), 10),
					);
			}
		},
	);
