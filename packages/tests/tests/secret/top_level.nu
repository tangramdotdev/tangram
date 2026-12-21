use ../../util/test.nu *

# A secret is created, read, written, listed, read by a build, and deleted at the top level, with no parent.

let local = server spawn --busybox

# Create the secret and get it.
"first" | tg secret create key | ignore
let data = tg secret get key | from json
assert equal $data.specifier "key" "the secret should have its specifier"
assert equal $data.parent? null "the secret should have no parent"
assert equal (tg secret read key) "first" "reading the secret should print its value"

# Write a new value and read it.
"second" | tg secret write key | ignore
let checksum = $"sha256:("second" | hash sha256)"
assert equal (tg secret read key) "second" "reading the secret should print its new value"

# List the secret at the top level.
let entries = tg list --local --no-groups --no-organizations --no-tags --no-users | from json
assert equal ($entries | get specifier) [key] "the secret should be listed at the top level"

# A build reads the secret.
let path = artifact {
	tangram.ts: ('
		import busybox from "busybox";
		const key = tg.secret("key", "' + $checksum + '");
		export default function () {
			return tg.build`printf "%s" "$KEY" > ${tg.output}`.env(tg.build(busybox)).env({ KEY: tg`${key}` });
		}
	'),
}
let output = tg build $path
assert equal (tg read $output) "second" "a build should read the top-level secret"

# Delete the secret.
tg secret delete key
failure (tg secret get key | complete) "getting a deleted secret should fail"
