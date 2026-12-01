import { randomBytes } from "node:crypto";
import * as fs from "node:fs/promises";
import * as path from "node:path";
import * as file from "./file.ts";
import { withCleanup } from "./interrupt.ts";
import * as keys from "./keys.ts";
import * as process_ from "./process.ts";
import { binaryName, type Target } from "./target.ts";
import { warn } from "./task.ts";

/** The Apple credentials of a signing session: the App Store Connect API key that authenticates notarytool, the temporary keychain that holds the Developer ID Application identity, and the identity's SHA-1 hash and name. */
export type Credentials = {
	apiKey: ApiKey;
	identity: string;
	keychain: string;
	name: string;
};

/** An App Store Connect API key, its PKCS#8 PEM private key and its IDs, which notarytool reads from a file that exists only during each call. */
export type ApiKey = {
	issuerId: string;
	key: Uint8Array;
	keyId: string;
};

/** An identity in a keychain, its SHA-1 hash and its name. */
export type Identity = {
	hash: string;
	name: string;
};

/** The intermediate certificates of Developer ID Application certificates, which the temporary keychain holds so that codesign can build the identity's chain. */
const intermediates = ["DeveloperIDCA.cer", "DeveloperIDG2CA.cer"];

/** The IDs of the App Store Connect API key. */
type KeyIds = {
	issuerId: string;
	keyId: string;
};

/** Serializes the changes of the keychain search list, so that concurrent signing sessions restore it correctly. */
let searchListLock: Promise<unknown> = Promise.resolve();

/** Sign the copies of macOS release binaries named tangram_<target> in a directory with the Developer ID identity from the local secrets, notarize them, and replace each copy with its signed copy. */
export const sign = async (directory: string, targets: Array<Target>) => {
	if (targets.length === 0) {
		return;
	}
	const binaries = targets.map((target) =>
		path.resolve(directory, binaryName(target)),
	);
	for (const binary of binaries) {
		if (!(await file.isFile(binary))) {
			throw new Error(`expected a staged executable at ${binary}`);
		}
	}
	const entitlements = path.resolve("packages/release/tangram.entitlements");
	try {
		await withCredentials(async (credentials) => {
			for (const binary of binaries) {
				await signBinary(binary, entitlements, credentials);
			}
		});
	} catch (error) {
		const message = error instanceof Error ? error.message : String(error);
		throw new Error(
			`failed to sign and notarize the macOS release binaries: ${message}`,
			{ cause: error },
		);
	}
};

/** Run a function with the Developer ID Application identity from the local secrets in a temporary keychain, which only this user can read, and the App Store Connect API key from the local secrets, and delete the keychain afterwards. */
export const withCredentials = async <T>(
	f: (credentials: Credentials) => Promise<T>,
): Promise<T> => {
	const ids = keyIds(await keys.read(keys.keys.appStoreConnectKeyIds));
	const p12 = await keys.bytes(keys.keys.developerId);
	const apiKey = await keys.bytes(keys.keys.appStoreConnectKey);
	const output = await withKeychain(p12, async (keychain, identities) => {
		// Find the Developer ID Application identity, which must be valid.
		const valid = await findIdentities(keychain, true);
		const developerIds = valid.filter((identity) =>
			identity.name.startsWith("Developer ID Application: "),
		);
		if (developerIds.length !== 1 || identities.length !== 1) {
			throw new Error(
				"expected the secret release/developer-id to hold one valid Developer ID Application identity",
			);
		}
		const identity = developerIds[0]!;

		// Run the function.
		const credentials = {
			apiKey: { issuerId: ids.issuerId, key: apiKey, keyId: ids.keyId },
			identity: identity.hash,
			keychain,
			name: identity.name,
		};
		return await f(credentials);
	});

	return output;
};

/** Run a function with the identities of a PKCS#12 file with an empty password imported in a temporary keychain in a directory that only this user can read, with the intermediate Developer ID certificates. The keychain is first in the user's keychain search list while the function runs, because codesign finds the certificates of an identity's chain only in the search list. Delete the keychain and the directory and take the keychain out of the search list afterwards, also when SIGINT or SIGTERM interrupts the release. */
export const withKeychain = async <T>(
	p12: Uint8Array,
	f: (keychain: string, identities: Array<Identity>) => Promise<T>,
): Promise<T> => {
	const output = await file.withPrivateDirectory(async (directory) => {
		// Write the PKCS#12 file.
		const p12Path = path.join(directory, "identity.p12");
		await file.writePrivate(p12Path, p12);

		// Create the keychain with a random password, without its timeout, and unlock it.
		const keychain = path.join(directory, "signing.keychain-db");
		const password = randomBytes(32).toString("hex");
		const cleanup = () => {
			Bun.spawnSync(["security", "delete-keychain", keychain], {
				stderr: "ignore",
				stdout: "ignore",
			});
			const list = parseSearchList(
				Bun.spawnSync(["security", "list-keychains", "-d", "user"], {
					stderr: "ignore",
				}).stdout.toString(),
			);
			if (list.includes(keychain)) {
				Bun.spawnSync(
					[
						"security",
						"list-keychains",
						"-d",
						"user",
						"-s",
						...list.filter((item) => item !== keychain),
					],
					{ stderr: "ignore", stdout: "ignore" },
				);
			}
		};
		const output = await withCleanup(cleanup, async () => {
			await withSearchListUnchanged(() =>
				security(["create-keychain", "-p", password, keychain]),
			);
			try {
				return await withKeychainInSearchList(keychain, async () => {
					await security(["set-keychain-settings", keychain]);
					await security(["unlock-keychain", "-p", password, keychain]);

					// Import the intermediate certificates and the identity, and let Apple's tools use its key without a prompt.
					for (const name of intermediates) {
						await security([
							"import",
							path.join(keys.publicKeys, name),
							"-k",
							keychain,
						]);
					}
					await security([
						"import",
						p12Path,
						"-k",
						keychain,
						"-f",
						"pkcs12",
						"-P",
						"",
						"-T",
						"/usr/bin/codesign",
					]);
					await fs.rm(p12Path);
					await security([
						"set-key-partition-list",
						"-S",
						"apple-tool:,apple:",
						"-s",
						"-k",
						password,
						keychain,
					]);

					// Run the function with the keychain's identities.
					const identities = await findIdentities(keychain, false);
					return await f(keychain, identities);
				});
			} finally {
				await withSearchListUnchanged(() =>
					security(["delete-keychain", keychain], { check: false }),
				);
			}
		});

		return output;
	});

	return output;
};

/** Run a function with a keychain first in the user's keychain search list, and take it out of the list afterwards. Concurrent sessions each add and remove only their own keychain, so that the list is restored once every session ends. */
const withKeychainInSearchList = async <T>(
	keychain: string,
	f: () => Promise<T>,
): Promise<T> => {
	await locked(async () => {
		const list = await searchList();
		await setSearchList([
			keychain,
			...list.filter((item) => item !== keychain),
		]);
	});
	try {
		return await f();
	} finally {
		await locked(async () => {
			const list = await searchList();
			if (list.includes(keychain)) {
				await setSearchList(list.filter((item) => item !== keychain));
			}
		});
	}
};

/** Find the code signing identities of a keychain, only the valid ones when requested. */
export const findIdentities = async (keychain: string, valid: boolean) => {
	const output = await process_.text([
		"security",
		"find-identity",
		...(valid ? ["-v"] : []),
		"-p",
		"codesigning",
		keychain,
	]);
	const identities: Array<Identity> = [];
	for (const match of output.matchAll(
		/^\s*\d+\) ([0-9A-F]{40}) "(.*)"(?: \([^)]*\))?$/gm,
	)) {
		const identity = { hash: match[1]!, name: match[2]! };
		if (!identities.some((other) => other.hash === identity.hash)) {
			identities.push(identity);
		}
	}

	return identities;
};

/** Submit a file to the notary service with the App Store Connect API key, poll the submission's status until the service decides, and require that it accepted the file. The key's file exists only during each notarytool call. A rejection reports the submission's ID, whose log explains it. */
export const notarize = async (
	submission: string,
	credentials: Credentials,
) => {
	// Submit the file.
	const submitted = await notarytool(credentials.apiKey, [
		"submit",
		submission,
	]);
	const id = submitted.id;
	if (typeof id !== "string" || !/^[0-9a-f-]+$/.test(id)) {
		throw new Error(
			`the notary service did not accept the submission of ${path.basename(submission)}: ${submitted.message ?? "no submission ID"}`,
		);
	}

	// Poll the status of the submission.
	let status = submitted.status;
	while (status === undefined || status === "In Progress") {
		await Bun.sleep(30_000);
		const info = await notarytool(credentials.apiKey, ["info", id]).catch(
			(error: unknown) => {
				throw new Error(
					`failed to get the status of the notary submission ${id}`,
					{ cause: error },
				);
			},
		);
		status = info.status;
	}
	if (status !== "Accepted") {
		throw new Error(
			`the notary service did not accept ${path.basename(submission)}: ${status}, see \`xcrun notarytool log ${id}\``,
		);
	}
};

/** Run a notarytool command with the App Store Connect API key in a file that exists only during the call, and parse its JSON output, also when the command fails. */
const notarytool = async (
	apiKey: ApiKey,
	args: Array<string>,
): Promise<{ id?: string; message?: string; status?: string }> => {
	const output = await file.withPrivateDirectory(async (directory) => {
		const keyPath = path.join(directory, `AuthKey_${apiKey.keyId}.p8`);
		await file.writePrivate(keyPath, apiKey.key);
		return await process_.run(
			[
				"xcrun",
				"notarytool",
				...args,
				"--key",
				keyPath,
				"--key-id",
				apiKey.keyId,
				"--issuer",
				apiKey.issuerId,
				"--output-format",
				"json",
			],
			{ check: false, stderr: "capture", stdout: "capture" },
		);
	});
	try {
		return JSON.parse(output.stdout) as {
			id?: string;
			message?: string;
			status?: string;
		};
	} catch {
		throw new Error(
			`notarytool ${args[0]} failed with exit code ${output.exitCode}: ${output.stderr.trim()}`,
		);
	}
};

/** Sign a binary with the hardened runtime and a secure timestamp, notarize it, and check its signature. */
const signBinary = async (
	binary: string,
	entitlements: string,
	credentials: Credentials,
) => {
	// Sign a copy of the binary.
	const name = path.basename(binary);
	warn(`==> Signing ${name}`);
	await file.withTemporaryDirectory(
		path.dirname(binary),
		".sign.",
		async (temporary) => {
			const copy = path.join(temporary, "tangram");
			await file.install(binary, copy, 0o755);
			await process_.exec([
				"codesign",
				"--force",
				"--sign",
				credentials.identity,
				"--keychain",
				credentials.keychain,
				"--options",
				"runtime",
				"--timestamp",
				"--entitlements",
				entitlements,
				copy,
			]);
			await process_.exec(["codesign", "--verify", "--strict", copy]);

			// Notarize the binary in a zip file, because the notary service does not accept a bare executable. A bare executable cannot be stapled, so Gatekeeper checks the ticket online.
			warn(`==> Notarizing ${name}`);
			const zip = path.join(temporary, `${name}.zip`);
			await process_.exec(["zip", "-j", "-q", "-X", zip, copy]);
			await notarize(zip, credentials);

			// Replace the binary with the signed copy.
			await fs.rename(copy, binary);
		},
	);
	warn(`==> Signed and notarized ${name}`);
};

/** Parse the IDs of the App Store Connect API key. */
const keyIds = (value: string): KeyIds => {
	let ids: Partial<KeyIds>;
	try {
		ids = JSON.parse(value) as Partial<KeyIds>;
	} catch {
		throw new Error("the secret release/app-store-connect-key-ids is not JSON");
	}
	if (
		typeof ids.keyId !== "string" ||
		!/^[0-9A-Z]+$/.test(ids.keyId) ||
		typeof ids.issuerId !== "string" ||
		!/^[0-9a-f-]+$/.test(ids.issuerId)
	) {
		throw new Error(
			"expected the secret release/app-store-connect-key-ids to hold a keyId and an issuerId",
		);
	}
	return { issuerId: ids.issuerId, keyId: ids.keyId };
};

/** Run a keychain command, ignoring its output, which can describe keys but never holds their values. */
const security = async (
	args: Array<string>,
	options: { check?: boolean } = {},
) => {
	await process_.run(["security", ...args], {
		check: options.check ?? true,
		stderr: "capture",
		stdout: "ignore",
	});
};

/** Run a keychain command that can change the user's keychain search list, and restore the list afterwards. */
const withSearchListUnchanged = <T>(f: () => Promise<T>) =>
	locked(async () => {
		const list = await searchList();
		try {
			return await f();
		} finally {
			const current = await searchList();
			if (current.join("\n") !== list.join("\n")) {
				await setSearchList(list);
			}
		}
	});

/** Get the user's keychain search list. */
const searchList = async () => {
	const output = await process_.text([
		"security",
		"list-keychains",
		"-d",
		"user",
	]);
	const list = parseSearchList(output);

	return list;
};

/** Parse the output of `security list-keychains`. */
const parseSearchList = (output: string) =>
	output
		.split("\n")
		.map((line) => line.trim().replace(/^"(.*)"$/, "$1"))
		.filter((line) => line.length > 0);

/** Set the user's keychain search list. */
const setSearchList = async (list: Array<string>) => {
	await process_.run(
		["security", "list-keychains", "-d", "user", "-s", ...list],
		{
			stderr: "capture",
			stdout: "ignore",
		},
	);
};

/** Run a function after the earlier changes of the keychain search list. */
const locked = <T>(f: () => Promise<T>): Promise<T> => {
	const output = searchListLock.then(f, f);
	searchListLock = output.catch(() => undefined);
	return output;
};
