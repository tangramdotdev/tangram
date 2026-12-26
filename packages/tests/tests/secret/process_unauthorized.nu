use ../../util/test.nu *

# A process whose owner lacks read on a secret fails with a clear error, and succeeds after a grant on the secret's parent group.

let local = server spawn --busybox --config { verification: { permissions: { searches: { unnamed: true } } }, authentication: { users: { providers: { insecure: true } } } }
let alice = tg login --raw --name alice | from json
let bob = tg login --raw --name bob | from json
tg --token $alice.token group create team
"s3cr3t" | tg --token $alice.token secret create team/key | ignore
let checksum = $"sha256:("s3cr3t" | hash sha256)"

let path = artifact {
	tangram.ts: ('
		import busybox from "busybox";
		const key = tg.secret("team/key", "' + $checksum + '");
		function inner() {
			return tg.build`printf "%s" "$KEY" > ${tg.output}`.env(tg.build(busybox)).env({ KEY: tg`${key}` });
		}
		export function first() { return inner(); }
		export function second() { return inner(); }
	'),
}

# Bob's process cannot read Alice's secret.
let output = tg --token $bob.token build $"($path)#first" | complete
failure $output "a process whose owner lacks read on the secret should fail"
assert ($output.stderr =~ "the secret does not exist or the principal may not read it") "the error should say that the owner may not read the secret"
assert ($output.stderr !~ "s3cr3t") "the error should not contain the value"

# After a grant on the group, Bob's process reads the secret.
tg --token $alice.token grant $bob.user.id read team
let output = tg --token $bob.token build $"($path)#second"
assert equal (tg --token $bob.token read $output) "s3cr3t" "a process whose owner has read on the parent group should read the secret"
