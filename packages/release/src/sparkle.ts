import {
	createPrivateKey,
	createPublicKey,
	generateKeyPairSync,
	verify,
} from "node:crypto";
import * as fs from "node:fs/promises";
import * as path from "node:path";
import { signaturePlaceholder } from "../sparkle.tg.ts";
import * as file from "./file.ts";
import * as keys from "./keys.ts";
import * as source from "./source.ts";
import * as stage from "./stage.ts";
import { info } from "./task.ts";
import * as tg from "./tg.ts";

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

/** The placeholder in an unsigned appcast for the Sparkle signature of the disk image, which the signing build replaces. */
export { signaturePlaceholder };

/** The update that an appcast describes. */
export type Update = {
	build: string;
	date: Date;
	length: number;
	minimumSystemVersion: string;
	url: string;
	version: string;
};

/** Create the Sparkle signing key and upload it to the key bucket, or recover the key that the bucket holds, store it in its local Tangram secret, and write its public key to packages/macos/SparklePublicKey.txt. */
export const bootstrap = async () => {
	if (await file.exists(publicKeyPath)) {
		throw new Error(`${publicKeyPath} already exists`);
	}
	const key = keys.keys.sparkle;
	let seed: string;
	if ((await keys.list(key.object)).includes(key.object)) {
		seed = keys.encode(key, await keys.download(key.object));
	} else {
		seed = generateSeed();
		await keys.upload(key, new TextEncoder().encode(`${seed}\n`));
	}
	await keys.put(key, seed);
	const publicKey = derivePublicKey(checkSeed(await keys.read(key)));
	const handle = await fs.open(publicKeyPath, "wx");
	try {
		await handle.writeFile(`${publicKey}\n`);
	} finally {
		await handle.close();
	}
	info(`wrote the Sparkle public key to ${publicKeyPath}`);
};

/** Write the appcast of a disk image's update, and sign the disk image and the appcast in a sandboxed build with the Sparkle key from its local Tangram secret. Check the disk image's signature against the app's public key. */
export const appcast = async (arg: {
	build: string;
	dmg: string;
	minimumSystemVersion: string;
	output: string;
	version: string;
}) => {
	const publicKey = (await Bun.file(publicKeyPath).text()).trim();
	if (Buffer.from(publicKey, "base64").length !== 32) {
		throw new Error("invalid Sparkle public key");
	}
	if (!buildNumber.test(arg.build)) {
		throw new Error("expected a positive macOS build number");
	}
	const update = {
		build: arg.build,
		date: new Date(),
		length: (await fs.stat(arg.dmg)).size,
		minimumSystemVersion: arg.minimumSystemVersion,
		url: `${packageHost}/${macosPrefix}/builds/${arg.build}/${path.basename(arg.dmg)}`,
		version: arg.version,
	};
	const text = appcastText(update);
	await file.withTemporaryDirectory(
		stage.directory,
		".sparkle.",
		async (temporary) => {
			// Sign the disk image and the appcast.
			const dmg = await tg.checkin(path.resolve(arg.dmg));
			const key = await keys.secret(keys.keys.sparkle);
			const signed = path.join(temporary, appcastName);
			await tg.buildCheckout(
				source.signing,
				"sparkle",
				{ appcast: text, dmg, key },
				signed,
				{ cached: false },
			);

			// Check the disk image's signature against the app's public key, and move the appcast into place.
			const signature = /sparkle:edSignature="([A-Za-z0-9+/=]+)"/.exec(
				await Bun.file(signed).text(),
			)?.[1];
			if (
				signature === undefined ||
				!verifySignature(
					publicKey,
					new Uint8Array(await Bun.file(arg.dmg).arrayBuffer()),
					signature,
				)
			) {
				throw new Error(
					"the Sparkle signature of the disk image does not match the app's public key",
				);
			}
			await file.install(signed, arg.output, 0o644);
		},
	);
};

/** Write the unsigned appcast of an update, with the placeholder of the disk image's signature. */
export const appcastText = (update: Update) => {
	const values = [
		update.build,
		update.minimumSystemVersion,
		update.url,
		update.version,
	];
	if (values.some((value) => !/^[0-9A-Za-z._~:/%+-]+$/.test(value))) {
		throw new Error("unexpected characters in the Sparkle update");
	}
	const text = `<?xml version="1.0" encoding="utf-8"?>
<rss xmlns:sparkle="http://www.andymatuschak.org/xml-namespaces/sparkle" version="2.0">
	<channel>
		<title>Tangram</title>
		<item>
			<title>${update.version}</title>
			<pubDate>${update.date.toUTCString()}</pubDate>
			<sparkle:version>${update.build}</sparkle:version>
			<sparkle:shortVersionString>${update.version}</sparkle:shortVersionString>
			<sparkle:minimumSystemVersion>${update.minimumSystemVersion}</sparkle:minimumSystemVersion>
			<enclosure url="${update.url}" length="${update.length}" type="application/octet-stream" sparkle:edSignature="${signaturePlaceholder}"/>
		</item>
	</channel>
</rss>
`;

	return text;
};

/** Check an Ed25519 signature of data against a base64 Sparkle public key. */
export const verifySignature = (
	publicKey: string,
	data: Uint8Array,
	signature: string,
) => {
	const prefix = Buffer.from("302a300506032b6570032100", "hex");
	const key = createPublicKey({
		format: "der",
		key: Buffer.concat([prefix, Buffer.from(publicKey, "base64")]),
		type: "spki",
	});
	const output = verify(null, data, key, Buffer.from(signature, "base64"));

	return output;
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

/** Check a base64 Ed25519 seed. */
const checkSeed = (seed: string) => {
	const bytes = Buffer.from(seed, "base64");
	if (bytes.length !== 32 || bytes.toString("base64") !== seed) {
		throw new Error("the Sparkle signing key is invalid");
	}
	return seed;
};
