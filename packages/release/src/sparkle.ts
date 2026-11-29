import {
	createPrivateKey,
	createPublicKey,
	generateKeyPairSync,
} from "node:crypto";
import * as fs from "node:fs/promises";
import * as path from "node:path";
import * as file from "./file.ts";
import * as keys from "./keys.ts";
import * as process_ from "./process.ts";
import * as source from "./source.ts";
import { info } from "./task.ts";

/** The object in the key bucket that holds the Sparkle signing key, the base64 encoding of its 32-byte Ed25519 seed. */
export const keyObject = "sparkle.key";

/** The committed public key of the Sparkle signing key, which the app verifies updates with. */
export const publicKeyPath = path.join(
	source.root,
	"packages/macos/SparklePublicKey.txt",
);

/** The name of the Sparkle appcast. */
export const appcastName = "appcast.xml";

/** The prefix of the macOS app's objects in the package bucket. */
export const macosPrefix = "stable/macos";

/** The host that serves the package bucket. */
export const packageHost =
	process.env.TANGRAM_PACKAGE_HOST ?? "https://pkgs.tangram.dev";

/** A macOS build number. */
export const buildNumber = /^[1-9][0-9]*$/;

/** Create the Sparkle signing key and upload it to the key bucket, or recover the key that the bucket holds, and write its public key to packages/macos/SparklePublicKey.txt. */
export const bootstrap = async () => {
	if (await file.exists(publicKeyPath)) {
		throw new Error(`${publicKeyPath} already exists`);
	}
	await keys.withSigningDirectory(async (directory) => {
		const objects = await keys.list(keyObject);
		let publicKey: string;
		if (objects.includes(keyObject)) {
			const key = await keys.download(directory, keyObject);
			publicKey = derivePublicKey(await readSeed(key));
		} else {
			const seed = generateSeed();
			const key = path.join(directory, keyObject);
			const handle = await fs.open(key, "wx", 0o600);
			try {
				await handle.writeFile(`${seed}\n`);
			} finally {
				await handle.close();
			}
			if ((await readSeed(key)) !== seed) {
				throw new Error("could not verify the Sparkle key");
			}
			await keys.upload(keyObject, key);
			publicKey = derivePublicKey(seed);
		}
		const handle = await fs.open(publicKeyPath, "wx");
		try {
			await handle.writeFile(`${publicKey}\n`);
		} finally {
			await handle.close();
		}
	});
	info(`wrote the Sparkle public key to ${publicKeyPath}`);
};

/** Sign the disk image with the Sparkle key from the key bucket, after checking the key against the app's public key, and write the appcast of the update. */
export const appcast = async (
	tool: string,
	dmg: string,
	output: string,
	build: string,
) => {
	const expected = (await Bun.file(publicKeyPath).text()).trim();
	if (Buffer.from(expected, "base64").length !== 32) {
		throw new Error("invalid Sparkle public key");
	}
	await keys.withSigningDirectory(async (directory) => {
		const key = await keys.download(directory, keyObject);
		const seed = await readSeed(key);
		if (derivePublicKey(seed) !== expected) {
			throw new Error("the R2 Sparkle key does not match the app's public key");
		}
		await generateAppcast(tool, dmg, output, build, seed);
	});
};

/** Derive the base64 public key of a base64 Ed25519 seed. */
export const derivePublicKey = (seed: string) => {
	const bytes = Buffer.from(seed, "base64");
	const prefix = Buffer.from("302e020100300506032b657004220420", "hex");
	const privateKey = createPrivateKey({
		format: "der",
		key: Buffer.concat([prefix, bytes]),
		type: "pkcs8",
	});
	const der = createPublicKey(privateKey).export({
		format: "der",
		type: "spki",
	});
	const publicKey = Buffer.from(der.subarray(der.length - 32)).toString(
		"base64",
	);

	return publicKey;
};

/** Generate a new base64 Ed25519 seed. */
export const generateSeed = () => {
	const { privateKey } = generateKeyPairSync("ed25519");
	const der = privateKey.export({ format: "der", type: "pkcs8" });
	const seed = Buffer.from(der.subarray(der.length - 32)).toString("base64");

	return seed;
};

/** Read a base64 Ed25519 seed from a key file. */
const readSeed = async (key: string) => {
	const seed = (await Bun.file(key).text()).trim();
	const bytes = Buffer.from(seed, "base64");
	if (bytes.length !== 32 || bytes.toString("base64") !== seed) {
		throw new Error("the Sparkle signing key is invalid");
	}
	return seed;
};

/** Run Sparkle's generate_appcast over a link to the disk image, with the seed on standard input, and move the appcast that it writes into place. */
const generateAppcast = async (
	tool: string,
	dmg: string,
	output: string,
	build: string,
	seed: string,
) => {
	if (!buildNumber.test(build)) {
		throw new Error("expected a positive macOS build number");
	}
	await file.withTemporaryDirectory(
		path.dirname(path.resolve(output)),
		"tmp",
		async (staging) => {
			await fs.link(dmg, path.join(staging, path.basename(dmg)));
			await process_.exec(
				[
					tool,
					"--ed-key-file",
					"-",
					"--download-url-prefix",
					`${packageHost}/${macosPrefix}/builds/${build}/`,
					"--maximum-versions",
					"1",
					"--maximum-deltas",
					"0",
					staging,
				],
				{ stdin: `${seed}\n` },
			);
			await fs.rename(path.join(staging, appcastName), output);
		},
	);
};
