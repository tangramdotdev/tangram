import { expect, test } from "bun:test";
import * as fs from "node:fs/promises";
import * as os from "node:os";
import * as path from "node:path";
import { withKeychain, withKeychainInSearchList } from "../src/codesign.ts";
import { exists } from "../src/file.ts";
import { check, timeout } from "./util.ts";

test.skipIf(process.platform !== "darwin")(
	"a temporary keychain holds a code signing identity from a PKCS#12 file with an empty password, which signs a binary with codesign, and the keychain is deleted and kept out of the keychain search list except while xcodebuild needs it there",
	async () => {
		const temporary = await fs.realpath(
			await fs.mkdtemp(path.join(os.tmpdir(), "tangram-codesign-test-")),
		);
		const options = {
			cwd: temporary,
			env: process.env as Record<string, string>,
		};
		try {
			// Create a throwaway self-signed code signing certificate, and export it with its key from a scratch keychain as a PKCS#12 file with an empty password, as Keychain Access does, because the keychain cannot import a PKCS#12 file that OpenSSL writes with an empty password.
			const name = "Tangram Release Test Signing";
			await check(
				[
					"openssl",
					"req",
					"-x509",
					"-newkey",
					"rsa:2048",
					"-nodes",
					"-days",
					"1",
					"-subj",
					`/CN=${name}`,
					"-addext",
					"basicConstraints=critical,CA:false",
					"-addext",
					"keyUsage=critical,digitalSignature",
					"-addext",
					"extendedKeyUsage=critical,codeSigning",
					"-keyout",
					"key.pem",
					"-out",
					"certificate.pem",
				],
				options,
			);
			await check(
				[
					"openssl",
					"pkcs12",
					"-export",
					"-legacy",
					"-inkey",
					"key.pem",
					"-in",
					"certificate.pem",
					"-out",
					"password.p12",
					"-passout",
					"pass:password",
				],
				options,
			);
			const scratch = path.join(temporary, "scratch.keychain-db");
			await check(
				["security", "create-keychain", "-p", "password", scratch],
				options,
			);
			try {
				await check(
					["security", "unlock-keychain", "-p", "password", scratch],
					options,
				);
				await check(
					[
						"security",
						"import",
						"password.p12",
						"-k",
						scratch,
						"-f",
						"pkcs12",
						"-P",
						"password",
					],
					options,
				);
				await check(
					[
						"security",
						"export",
						"-k",
						scratch,
						"-t",
						"identities",
						"-f",
						"pkcs12",
						"-P",
						"",
						"-o",
						"identity.p12",
					],
					options,
				);
			} finally {
				await check(["security", "delete-keychain", scratch], options);
			}
			const p12 = new Uint8Array(
				await Bun.file(path.join(temporary, "identity.p12")).arrayBuffer(),
			);

			// Build a binary to sign.
			await Bun.write(
				path.join(temporary, "main.c"),
				"int main(void) { return 0; }\n",
			);
			await check(["cc", "-o", "binary", "main.c"], options);
			const binary = path.join(temporary, "binary");

			// Sign the binary with the identity in a temporary keychain.
			const searchList = await check(
				["security", "list-keychains", "-d", "user"],
				options,
			);
			let keychainPath = "";
			await withKeychain(p12, async (keychain, identities) => {
				keychainPath = keychain;
				expect(identities.map((identity) => identity.name)).toEqual([name]);
				expect(
					await check(["security", "list-keychains", "-d", "user"], options),
				).toBe(searchList);
				await withKeychainInSearchList(keychain, async () => {
					const list = await check(
						["security", "list-keychains", "-d", "user"],
						options,
					);
					expect(list.split("\n")[0]!.trim()).toBe(`"${keychain}"`);
				});
				expect(
					await check(["security", "list-keychains", "-d", "user"], options),
				).toBe(searchList);
				await check(
					[
						"codesign",
						"--force",
						"--sign",
						identities[0]!.hash,
						"--keychain",
						keychain,
						"--options",
						"runtime",
						binary,
					],
					options,
				);
			});

			// The binary is signed by the identity, and the keychain is gone.
			await check(["codesign", "--verify", "--strict", binary], options);
			const details = await Bun.spawn(["codesign", "-dvv", binary], {
				stderr: "pipe",
			}).stderr.text();
			expect(details).toContain(`Authority=${name}`);
			expect(await exists(path.dirname(keychainPath))).toBe(false);
			expect(
				await check(["security", "list-keychains", "-d", "user"], options),
			).toBe(searchList);
		} finally {
			await fs.rm(temporary, { force: true, recursive: true });
		}
	},
	timeout,
);
