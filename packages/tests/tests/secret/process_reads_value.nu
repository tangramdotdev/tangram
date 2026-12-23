use ../../util/test.nu *

# A sandboxed build sees a secret's value in a string env entry, given directly or in a template, sees the secret's TGON in a value entry, and reads the value with read.

let local = server spawn --busybox --config { authentication: { users: { providers: { insecure: true } } } }
let alice = tg login --raw --name alice | from json
tg --token $alice.token group create team
"s3cr3t" | tg --token $alice.token secret create team/key | ignore
let checksum = $"sha256:("s3cr3t" | hash sha256)"

let path = artifact {
	tangram.ts: ('
		import busybox from "busybox";
		const key = tg.secret("team/key", "' + $checksum + '");
		export function string() {
			return tg.build`printf "%s" "$KEY" > ${tg.output}`.env(tg.build(busybox)).env({ KEY: tg`key=${key}` });
		}
		export function bare() {
			return tg.build`printf "%s" "$KEY" > ${tg.output}`.env(tg.build(busybox)).env({ KEY: key });
		}
		export function value() {
			return tg.build`printf "%s" "$KEY" > ${tg.output}`.env(tg.build(busybox)).env({ KEY: tg.Command.Value.value(key) });
		}
		export async function read() {
			const value = tg.Secret.expect(tg.process.env.KEY);
			return tg.file(await value.read());
		}
		export function child() {
			return tg.build(read).env({ KEY: tg.Command.Value.value(key) });
		}
	'),
}

# A string entry renders the value.
let output = tg --token $alice.token build $"($path)#string"
assert equal (tg --token $alice.token read $output) "key=s3cr3t" "a string entry should render the secret's value"

# A secret given directly as an env value renders the value, as an artifact or a placeholder does.
let output = tg --token $alice.token build $"($path)#bare"
assert equal (tg --token $alice.token read $output) "s3cr3t" "a secret env value should render the secret's value"

# A value entry renders the secret's TGON, which does not contain the value.
let output = tg --token $alice.token build $"($path)#value"
let rendered = tg --token $alice.token read $output
assert equal $rendered ('tg.secret("team/key", "' + $checksum + '")') "a value entry should render the secret's TGON"

# A child process that is passed the secret reads it as the same owner.
let output = tg --token $alice.token build $"($path)#child"
assert equal (tg --token $alice.token read $output) "s3cr3t" "a child process should read the secret's value"
