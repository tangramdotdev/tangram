use ../../util/test.nu *

# A user who creates a top-level secret administers it, and another user may neither use nor claim it until granted read.

let local = server spawn --busybox --config { verification: { permissions: { searches: { unnamed: true } } }, authentication: { users: { providers: { insecure: true } } } }
let alice = tg login --raw --name alice | from json
let bob = tg login --raw --name bob | from json
"s3cr3t" | tg --token $alice.token secret create key | ignore
let checksum = $"sha256:("s3cr3t" | hash sha256)"
assert equal (tg --token $alice.token secret read key) "s3cr3t" "the creator should read the secret"

# Bob may neither read, write, delete, nor claim the secret.
failure (tg --token $bob.token secret read key | complete) "another user should not read the secret"
failure ("other" | tg --token $bob.token secret write key | complete) "another user should not write the secret"
failure (tg --token $bob.token secret delete key | complete) "another user should not delete the secret"
failure ("other" | tg --token $bob.token secret create key | complete) "another user should not claim the specifier"

# Bob's process cannot read the secret.
let path = artifact {
	tangram.ts: ('
		import busybox from "busybox";
		const key = tg.secret("key", "' + $checksum + '");
		function inner() {
			return tg.build`printf "%s" "$KEY" > ${tg.output}`.env(tg.build(busybox)).env({ KEY: tg`${key}` });
		}
		export function first() { return inner(); }
		export function second() { return inner(); }
	'),
}
let output = tg --token $bob.token build $"($path)#first" | complete
failure $output "a process whose owner lacks read on the secret should fail"

# After a grant on the secret, Bob's process reads it.
tg --token $alice.token grant $bob.user.id read key
assert equal (tg --token $bob.token secret read key) "s3cr3t" "a grant of read should allow reading the secret"
let output = tg --token $bob.token build $"($path)#second"
assert equal (tg --token $bob.token read $output) "s3cr3t" "a process whose owner has read should read the secret"
failure ("other" | tg --token $bob.token secret write key | complete) "a grant of read should not allow writing the secret"

# Alice deletes the secret.
tg --token $alice.token secret delete key
failure (tg --token $alice.token secret get key | complete) "getting a deleted secret should fail"
