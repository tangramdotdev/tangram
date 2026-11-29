use ../../util/test.nu *

# A wrong checksum fails the process, and a process must read a secret with a checksum unless its sandbox has network access.

let local = server spawn --busybox --config { authentication: { users: { providers: { insecure: true } } } }
let alice = tg login --verbose --name alice | from json
tg --token $alice.token group create team
"s3cr3t" | tg --token $alice.token secret create team/key | ignore
let wrong = $"sha256:("other" | hash sha256)"
let actual = "s3cr3t" | hash sha256

let path = artifact {
	tangram.ts: ('
		import busybox from "busybox";
		export function wrong() {
			const key = tg.secret("team/key", "' + $wrong + '");
			return tg.build`printf "%s" "$KEY" > ${tg.output}`.env(tg.build(busybox)).env({ KEY: tg`${key}` });
		}
		export function build() {
			const key = tg.secret("team/key");
			return tg.build`printf "%s" "$KEY" > ${tg.output}`.env(tg.build(busybox)).env({ KEY: tg`${key}` });
		}
		export function run() {
			const key = tg.secret("team/key");
			return tg.run`printf "%s" "$KEY"`.env(tg.build(busybox)).env({ KEY: tg`${key}` }).sandbox();
		}
		export function network() {
			const key = tg.secret("team/key");
			return tg.run`printf "%s" "$KEY"`.env(tg.build(busybox)).env({ KEY: tg`${key}` }).network(true);
		}
	'),
}

# A wrong checksum fails the process.
let output = tg --token $alice.token build $"($path)#wrong" | complete
failure $output "a wrong checksum should fail the process"
assert ($output.stderr =~ "the secret's checksum does not match") "the error should say that the checksum does not match"
assert ($output.stderr !~ "s3cr3t") "the error should not contain the value"
assert ($output.stderr !~ $actual) "the error should not contain the value's checksum"

# A process without network access cannot read a secret without a checksum.
let output = tg --token $alice.token build $"($path)#build" | complete
failure $output "a build without network access should not read a secret without a checksum"
assert ($output.stderr =~ "network access is disabled for the origin sandbox") "the error should say that network access is disabled"
let output = tg --token $alice.token run $"($path)#run" | complete
failure $output "a run without network access should not read a secret without a checksum"
assert ($output.stderr =~ "network access is disabled for the origin sandbox") "the error should say that network access is disabled"

# A process with network access reads a secret without a checksum.
let output = tg --token $alice.token run $"($path)#network"
assert equal $output "s3cr3t" "a process with network access should read a secret without a checksum"
