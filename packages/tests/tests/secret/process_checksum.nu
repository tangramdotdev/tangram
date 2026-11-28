use ../../util/test.nu *

# A wrong checksum fails the process, and a cacheable process must read a secret with a checksum, while a process that is not cacheable may read it without one.

let local = server spawn --busybox --config { authentication: { users: { providers: { insecure: true } } } }
let alice = tg login --verbose --name alice | from json
tg --token $alice.token group create team
"s3cr3t" | tg --token $alice.token secret create team/key | ignore
let wrong = $"sha256:("other" | hash sha256)"

let path = artifact {
	tangram.ts: ('
		import busybox from "busybox";
		export function wrong() {
			const key = tg.secret("team/key", "' + $wrong + '");
			return tg.build`printf "%s" "$KEY" > ${tg.output}`.env(tg.build(busybox)).env({ KEY: tg`${key}` });
		}
		export function cacheable() {
			const key = tg.secret("team/key");
			return tg.build`printf "%s" "$KEY" > ${tg.output}`.env(tg.build(busybox)).env({ KEY: tg`${key}` });
		}
		export function uncacheable() {
			const key = tg.secret("team/key");
			return tg.run`printf "%s" "$KEY"`.env(tg.build(busybox)).env({ KEY: tg`${key}` }).sandbox();
		}
	'),
}

# A wrong checksum fails the process.
let output = tg --token $alice.token build $"($path)#wrong" | complete
failure $output "a wrong checksum should fail the process"
assert ($output.stderr =~ "the secret's checksum does not match") "the error should say that the checksum does not match"
assert ($output.stderr !~ "s3cr3t") "the error should not contain the value"

# A cacheable process cannot read a secret without a checksum.
let output = tg --token $alice.token build $"($path)#cacheable" | complete
failure $output "a cacheable process should not read a secret without a checksum"
assert ($output.stderr =~ "a cacheable process must read a secret with a checksum") "the error should say that a checksum is required"

# A process that is not cacheable reads a secret without a checksum.
let output = tg --token $alice.token run $"($path)#uncacheable"
assert equal $output "s3cr3t" "a process that is not cacheable should read a secret without a checksum"
