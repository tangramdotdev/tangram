import { expect, test } from "bun:test";
import { randomBytes } from "node:crypto";
import * as fs from "node:fs/promises";
import * as os from "node:os";
import * as path from "node:path";
import { appcastItem } from "../src/publish.ts";
import {
	appcastText,
	derivePublicKey,
	generateSeed,
	verifySignature,
} from "../src/sparkle.ts";
import { Artifact, Secret, serialize, type Value } from "../src/tg.ts";
import { timeout } from "./util.ts";

/** A test's context: its temporary directory, the group of its secrets, and the secrets that it created. */
type Context = {
	env: Record<string, string>;
	group: string;
	secrets: Array<string>;
	temporary: string;
};

/** The repository that holds the signing builds. */
const repository = path.resolve(import.meta.dir, "../../..");

/** The module of the signing builds. */
const signing = path.join(repository, "packages/release/sign.tg.ts");

/** The module of the throwaway keys and the unsigned packages of the tests. */
const fixture = path.join(import.meta.dir, "fixture/keys.tg.ts");

/** Whether the server that tg uses can hold local secrets, which the signing builds read. The tests use that server, rather than a temporary one, so that they reuse its builds of the signing tools, and they skip when its config does not set `"accounts": true`. */
const localSecrets = await (async () => {
	const group = `release-test-${randomBytes(8).toString("hex")}`;
	const output = Bun.spawnSync(
		[
			"tg",
			"secret",
			"create",
			"--local",
			"--create-ancestors",
			`${group}/probe`,
		],
		{
			stderr: "pipe",
			stdin: new TextEncoder().encode("probe"),
			stdout: "ignore",
		},
	);
	if (output.exitCode !== 0) {
		return false;
	}
	Bun.spawnSync(["tg", "secret", "delete", "--local", `${group}/probe`]);
	Bun.spawnSync(["tg", "group", "delete", "--local", group]);
	return true;
})();

test.skipIf(process.platform !== "linux" || !localSecrets)(
	"the apt, rpm, and apk signing builds sign with throwaway keys from secrets, date the apt Release file, the rpm repomd.xml and its timestamps, and their signatures at the publication time, verify the signatures against the public keys, and fail against another public key",
	async () => {
		await withContext(async (context) => {
			// Generate the throwaway keys and the unsigned packages.
			const keys = path.join(context.temporary, "keys");
			const [rpmPackages, apkPackages, apkIndexes] = await Promise.all([
				build(context, `${fixture}#rpm`),
				build(context, `${fixture}#apk`),
				build(context, `${fixture}#index`),
				tg(context, [
					"build",
					`${fixture}#keys`,
					"--cached=false",
					`--checkout=${keys}`,
				]),
			]);

			// Store the keys in secrets, and check in the public keys and the release file.
			const read = (name: string) => fs.readFile(path.join(keys, name), "utf8");
			const openpgp = await secret(
				context,
				`${context.group}/openpgp`,
				await read("openpgp.asc"),
			);
			const apk = await secret(
				context,
				`${context.group}/apk`,
				await read("apk.rsa"),
			);
			const signer = await read("openpgp.fingerprint");
			const [
				publicKey,
				otherPublicKey,
				apkPublicKey,
				otherApkPublicKey,
				release,
				repomd,
			] = await Promise.all([
				checkin(context, path.join(keys, "openpgp.pub")),
				checkin(context, path.join(keys, "other.pub")),
				checkin(context, path.join(keys, "apk.rsa.pub")),
				checkin(context, path.join(keys, "other-apk.rsa.pub")),
				write(
					context,
					"Release",
					"Origin: Tangram\nDate: Sat, 01 Jan 2000 00:00:00 +0000\nSuite: stable\n",
				).then((file) => checkin(context, file)),
				write(
					context,
					"repomd.xml",
					'<?xml version="1.0" encoding="UTF-8"?>\n<repomd xmlns="http://linux.duke.edu/metadata/repo">\n  <revision>946684800</revision>\n  <data type="primary">\n    <timestamp>946684800</timestamp>\n  </data>\n  <data type="filelists">\n    <timestamp>946684800</timestamp>\n  </data>\n</repomd>\n',
				).then((file) => checkin(context, file)),
			]);

			// Capture the publication time, which the builds date the metadata at.
			const time = Math.floor(Date.now() / 1000);

			// Run the signing builds, and the builds that verify against another public key.
			const [apt, rpm, metadata, signedApk, apkIndex, ...failures] =
				await Promise.all([
					signed(context, "apt", {
						key: openpgp,
						publicKey,
						release,
						signer,
						time,
					}),
					signed(context, "rpmPackages", {
						key: openpgp,
						packages: rpmPackages,
						publicKey,
						signer,
					}),
					signed(context, "rpmMetadata", {
						key: openpgp,
						publicKey,
						repomd,
						signer,
						time,
					}),
					signed(context, "apkPackages", {
						key: apk,
						packages: apkPackages,
						publicKey: apkPublicKey,
					}),
					signed(context, "apkIndex", {
						indexes: apkIndexes,
						key: apk,
						packageName: "hello",
						publicKey: apkPublicKey,
					}),
					run(
						context,
						signArgs(context, "apt", {
							key: openpgp,
							publicKey: otherPublicKey,
							release,
							signer,
							time,
						}),
					),
					run(
						context,
						signArgs(context, "rpmMetadata", {
							key: openpgp,
							publicKey: otherPublicKey,
							repomd,
							signer,
							time,
						}),
					),
					run(
						context,
						signArgs(context, "apkPackages", {
							key: apk,
							packages: apkPackages,
							publicKey: otherApkPublicKey,
						}),
					),
				]);

			// Check the outputs, and that every build against another public key failed. The metadata is dated at the publication time, and every signature at the time that it was made, rather than at the reproducible source date.
			const date = new Date(time * 1000).toUTCString().replace("GMT", "+0000");
			const released = await fs.readFile(path.join(apt, "Release"), "utf8");
			expect(released).toBe(`Origin: Tangram\nDate: ${date}\nSuite: stable\n`);
			const inRelease = await fs.readFile(path.join(apt, "InRelease"), "utf8");
			expect(inRelease).toContain("-----BEGIN PGP SIGNED MESSAGE-----");
			expect(inRelease).toContain(`Date: ${date}\nSuite: stable`);
			expect(signatureTime(inRelease)).toBeGreaterThanOrEqual(time);
			const releaseSignature = await fs.readFile(
				path.join(apt, "Release.gpg"),
				"utf8",
			);
			expect(signatureTime(releaseSignature)).toBeGreaterThanOrEqual(time);
			expect(await fs.readFile(path.join(apt, "tangram-apt.asc"), "utf8")).toBe(
				await read("openpgp.pub"),
			);
			expect((await fs.readdir(rpm)).sort()).toEqual([
				"RPM-GPG-KEY-tangram",
				"hello-1.0.0-1.noarch.rpm",
			]);
			const revised = await fs.readFile(
				path.join(metadata, "repodata/repomd.xml"),
				"utf8",
			);
			expect(revised).toContain(`<revision>${time}</revision>`);
			expect(revised.split(`<timestamp>${time}</timestamp>`)).toHaveLength(3);
			expect(revised).not.toContain("946684800");
			const repomdSignature = await fs.readFile(
				path.join(metadata, "repodata/repomd.xml.asc"),
				"utf8",
			);
			expect(signatureTime(repomdSignature)).toBeGreaterThanOrEqual(time);
			expect(await fs.readdir(path.join(signedApk, "x86_64"))).toEqual([
				"hello-1.0.0-r0.apk",
			]);
			expect(await fs.readdir(path.join(apkIndex, "x86_64"))).toEqual([
				"APKINDEX.tar.gz",
			]);
			for (const failure of failures) {
				expect(failure.exitCode).not.toBe(0);
			}
		});
	},
	timeout,
);

test.skipIf(process.platform !== "darwin" || !localSecrets)(
	"the Sparkle signing build signs a disk image and its appcast with a throwaway seed from a secret, and the publisher reads the signed appcast",
	async () => {
		await withContext(async (context) => {
			// Store a throwaway seed in a secret, and write the disk image and its unsigned appcast.
			const seed = generateSeed();
			const key = await secret(context, `${context.group}/sparkle`, seed);
			const contents = "disk image";
			const dmg = await checkin(
				context,
				await write(context, "Tangram.dmg", contents),
			);
			const url = "https://pkgs.tangram.dev/stable/macos/builds/7/Tangram.dmg";
			const appcast = appcastText({
				build: "7",
				date: new Date(0),
				length: contents.length,
				minimumSystemVersion: "15.0",
				url,
				version: "1.2.3",
			});

			// Sign the disk image and the appcast, and check the disk image's signature against the seed's public key.
			const output = await signed(context, "sparkle", { appcast, dmg, key });
			const item = appcastItem(await fs.readFile(output, "utf8"));
			expect(item.build).toBe(7);
			expect(item.shortVersionString).toBe("1.2.3");
			expect(item.enclosure?.url).toBe(url);
			expect(item.enclosure?.length).toBe(String(contents.length));
			const signature = item.enclosure?.edSignature ?? "";
			const data = new TextEncoder().encode(contents);
			expect(verifySignature(derivePublicKey(seed), data, signature)).toBe(
				true,
			);
			expect(
				verifySignature(derivePublicKey(generateSeed()), data, signature),
			).toBe(false);
		});
	},
	timeout,
);

/** Read the creation time, in seconds, of the first armored OpenPGP signature in a text, from the creation time subpacket of its version 4 signature packet. */
const signatureTime = (text: string) => {
	// Decode the armored signature.
	const armor =
		/-----BEGIN PGP SIGNATURE-----\n(?:[^\n]+: [^\n]*\n)*\n([\s\S]*?)\n(?:=[^\n]*\n)?-----END PGP SIGNATURE-----/.exec(
			text,
		);
	if (armor === null) {
		throw new Error("expected an armored OpenPGP signature");
	}
	const bytes = Buffer.from(armor[1]!.replaceAll("\n", ""), "base64");

	// Skip the packet header.
	let offset = 1;
	if ((bytes[0]! & 0x40) !== 0) {
		const first = bytes[1]!;
		offset = first < 192 ? 2 : first < 224 ? 3 : 6;
	} else {
		offset = 1 + [1, 2, 4][bytes[0]! & 3]!;
	}
	if (bytes[offset] !== 4) {
		throw new Error("expected a version 4 signature packet");
	}

	// Find the creation time in the hashed subpackets.
	const end = offset + 6 + bytes.readUInt16BE(offset + 4);
	let position = offset + 6;
	while (position < end) {
		let length = bytes[position]!;
		position += 1;
		if (length >= 255) {
			length = bytes.readUInt32BE(position);
			position += 4;
		} else if (length >= 192) {
			length = ((length - 192) << 8) + bytes[position]! + 192;
			position += 1;
		}
		if ((bytes[position]! & 0x7f) === 2) {
			return bytes.readUInt32BE(position + 1);
		}
		position += length;
	}
	throw new Error("expected the creation time of the signature");
};

/** Run a test with a temporary directory and a group for its secrets, and delete them afterwards. */
const withContext = async (f: (context: Context) => Promise<void>) => {
	const temporary = await fs.realpath(
		await fs.mkdtemp(path.join(os.tmpdir(), "tangram-release-sign-test-")),
	);
	const context = {
		env: process.env as Record<string, string>,
		group: `release-test-${randomBytes(8).toString("hex")}`,
		secrets: [],
		temporary,
	};
	try {
		await fs.mkdir(path.join(temporary, "outputs"));
		await f(context);
	} finally {
		for (const specifier of context.secrets) {
			await run(context, ["secret", "delete", "--local", specifier]);
		}
		await run(context, ["group", "delete", "--local", context.group]);
		await fs.rm(temporary, { force: true, recursive: true });
	}
};

/** Run tg, and get its exit code and output. */
const run = async (context: Context, args: Array<string>, stdin?: string) => {
	const subprocess = Bun.spawn(["tg", ...args], {
		cwd: context.temporary,
		env: context.env,
		stderr: "pipe",
		stdin: stdin === undefined ? "ignore" : new TextEncoder().encode(stdin),
		stdout: "pipe",
	});
	const [stdout, stderr, exitCode] = await Promise.all([
		new Response(subprocess.stdout).text(),
		new Response(subprocess.stderr).text(),
		subprocess.exited,
	]);
	return { exitCode, stderr, stdout };
};

/** Run tg, fail if it fails, and get its standard output. */
const tg = async (context: Context, args: Array<string>, stdin?: string) => {
	const output = await run(context, args, stdin);
	if (output.exitCode !== 0) {
		throw new Error(`tg ${args[0]} failed\n${output.stderr}`);
	}
	return output.stdout.trim();
};

/** Get the ID of a printed reference. */
const id = (output: string) => output.split("?")[0]!.trim();

/** Build an export, and get its output. */
const build = async (context: Context, reference: string) =>
	new Artifact(id(await tg(context, ["build", reference])));

/** Check in a file. */
const checkin = async (context: Context, file: string) =>
	new Artifact(
		id(
			await tg(context, ["checkin", "--root", "--no-lock", "--no-watch", file]),
		),
	);

/** Write a file in the test's directory, and get its path. */
const write = async (context: Context, name: string, text: string) => {
	const file = path.join(context.temporary, name);
	await Bun.write(file, text);
	return file;
};

/** Create a secret with a value, without its trailing line ending, and get it with its checksum. */
const secret = async (context: Context, specifier: string, value: string) => {
	const checksum = await tg(
		context,
		["secret", "create", "--local", "--create-ancestors", specifier],
		value,
	);
	context.secrets.push(specifier);
	return new Secret(specifier, checksum);
};

/** The arguments of a signing build that checks out its output. */
const signArgs = (
	context: Context,
	name: string,
	arg: Record<string, Value>,
) => [
	"build",
	`${signing}#${name}`,
	"--cached=false",
	"--arg-value",
	serialize(arg),
	`--checkout=${path.join(context.temporary, "outputs", `${name}-${crypto.randomUUID()}`)}`,
];

/** Run a signing build, and get the path of its checked out output. */
const signed = async (
	context: Context,
	name: string,
	arg: Record<string, Value>,
) => {
	const args = signArgs(context, name, arg);
	await tg(context, args);
	return args.at(-1)!.replace("--checkout=", "");
};
