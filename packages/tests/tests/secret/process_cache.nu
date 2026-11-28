use ../../util/test.nu *

# A build with a secret's checksum is a cache hit when it runs again, a changed value leaves the cached process with the old checksum in place, and a command with the new checksum runs.

let local = server spawn --busybox --config { authentication: { users: { providers: { insecure: true } } } }
let alice = tg login --verbose --name alice | from json
tg --token $alice.token group create team
let first = "first" | tg --token $alice.token secret create team/key | str trim

def secret_module [checksum: string] {
	artifact {
		tangram.ts: ('
			import busybox from "busybox";
			const key = tg.secret("team/key", "' + $checksum + '");
			export default function () {
				return tg.build`printf "%s" "$KEY" > ${tg.output}`.env(tg.build(busybox)).env({ KEY: tg`${key}` });
			}
		'),
	}
}

# The second build of the same command is a cache hit.
let path = secret_module $first
let a = tg --token $alice.token build --detach --verbose $path | from json
tg --token $alice.token wait $a.process | ignore
let b = tg --token $alice.token build --detach --verbose $path | from json
tg --token $alice.token wait $b.process | ignore
let a_child = tg --token $alice.token process children --no-tokens $a.process | from json | get 0.process
let b_child = tg --token $alice.token process children --no-tokens $b.process | from json | get 0.process
assert equal $a_child $b_child "the build with the secret's checksum should be a cache hit"

# Changing the value leaves the cached process with the old checksum in place.
let second = "second" | tg --token $alice.token secret write team/key | str trim
let c = tg --token $alice.token build --detach --verbose $path | from json
tg --token $alice.token wait $c.process | ignore
let c_child = tg --token $alice.token process children --no-tokens $c.process | from json | get 0.process
assert equal $a_child $c_child "the cached process with the old checksum should be reused"

# A command with the new checksum runs and sees the new value.
let path = secret_module $second
let output = tg --token $alice.token build $path
assert equal (tg --token $alice.token read $output) "second" "a command with the new checksum should run with the new value"
