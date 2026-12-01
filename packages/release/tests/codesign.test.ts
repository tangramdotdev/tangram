import { expect, test } from "bun:test";
import * as fs from "node:fs/promises";
import * as os from "node:os";
import * as path from "node:path";
import { withKeychain } from "../src/codesign.ts";
import { exists } from "../src/file.ts";
import { check, timeout } from "./util.ts";

test.skipIf(process.platform !== "darwin")(
	"a temporary keychain holds a code signing identity from a PKCS#12 file with an empty password, which is first in the keychain search list while it signs a binary with codesign, and the keychain is deleted and taken out of the search list afterwards, also when SIGTERM interrupts the session",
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
				const list = await check(
					["security", "list-keychains", "-d", "user"],
					options,
				);
				const lines = (text: string) =>
					text.split("\n").map((line) => line.trim().replaceAll('"', ""));
				expect(lines(list)).toEqual([keychain, ...lines(searchList)]);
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

			// Interrupt a session with SIGTERM, which deletes the keychain and its directory and restores the search list.
			const script = path.join(temporary, "session.ts");
			await Bun.write(
				script,
				`import { withKeychain } from ${JSON.stringify(path.resolve(import.meta.dir, "../src/codesign.ts"))};\nconst p12 = new Uint8Array(await Bun.file(${JSON.stringify(path.join(temporary, "identity.p12"))}).arrayBuffer());\nawait withKeychain(p12, async (keychain) => {\n\tconsole.log(keychain);\n\tawait new Promise(() => {});\n});\n`,
			);
			const session = Bun.spawn(["bun", script], {
				stderr: "inherit",
				stdout: "pipe",
			});
			const reader = session.stdout.getReader();
			let printed = "";
			while (!printed.includes("\n")) {
				const chunk = await reader.read();
				if (chunk.done) {
					break;
				}
				printed += new TextDecoder().decode(chunk.value);
			}
			const interrupted = printed.trim();
			expect(interrupted).toEndWith("signing.keychain-db");
			expect(await exists(interrupted)).toBe(true);
			session.kill("SIGTERM");
			expect(await session.exited).toBe(143);
			expect(await exists(path.dirname(interrupted))).toBe(false);
			expect(
				await check(["security", "list-keychains", "-d", "user"], options),
			).toBe(searchList);
		} finally {
			await fs.rm(temporary, { force: true, recursive: true });
		}
	},
	timeout,
);
