use ../../util/test.nu *

# A secret's value does not appear in the process, the command that it holds, or its log, unless the process prints it.

let local = server spawn --busybox --config { authentication: { users: { providers: { insecure: true } } } }
let alice = tg login --raw --name alice | from json
tg --token $alice.token group create team
"s3cr3t" | tg --token $alice.token secret create team/key | ignore
let checksum = $"sha256:("s3cr3t" | hash sha256)"

let path = artifact {
	tangram.ts: ('
		import busybox from "busybox";
		const key = tg.secret("team/key", "' + $checksum + '");
		export default function () {
			return tg.build`echo hello; printf "%s" "$KEY" > ${tg.output}`.env(tg.build(busybox)).env({ KEY: tg`${key}` }).named("child");
		}
	'),
}

let output = tg --token $alice.token build --detach --raw $path | from json
tg --token $alice.token wait $output.process | ignore
let child = tg --token $alice.token process children --all-columns $output.process | from json | where {|child| $child.name.custom? == 'child' } | get 0.id
let process = tg --token $alice.token process get $child
assert ($process !~ "s3cr3t") "the process should not contain the value"
let command = $process | from json | get command | to json
assert ($command =~ '"secret"') "the process's command should refer to the secret"
let log = tg --token $alice.token log $child
assert ($log !~ "s3cr3t") "the log should not contain the value"
