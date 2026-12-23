use ../../util/test.nu *

# Resume a partially consumed pipe and preserve the unread bytes across the restart.
if $nu.os-info.name != 'linux' {
	skip_test 'this test requires the Linux builtin backend'
}

let local = server spawn --config { runner: { sandbox_pool_size: 0 } }
let sandbox = tg sandbox create --wait --no-ttl | referent node
let path = artifact {
	tangram.ts: '
		export default async () => {
			const child = await tg.spawn({
				args: ["-ec", "printf firstsecond; read -r line; echo $line"],
				executable: "/bin/sh",
			}).stdin("pipe").stdout("pipe").sandbox();
			await child.wait();
		};
	',
}
let parent = tg spawn $'--sandbox=($sandbox)' $path | referent node
let process = timeout 30s tg process children --no-timeout --length 1 $parent | from json | first | get id
let first = timeout 30s tg process stdio read $process --stream stdout --length 5 --no-timeout
assert equal $first first
kill --signal 2 $local.pid
wait_for_exit --timeout 30sec $local.pid
let local = server start $local
success ("third\n" | timeout 30s tg process stdio write $process --stream stdin | complete)
let rest = timeout 30s tg process stdio read $process --stream stdout --position 5 --no-timeout
assert equal ($rest | str trim) secondthird
assert equal (timeout 30s tg wait $process | from json | get exit) 0
let outcome = timeout 30s tg wait $parent | from json
assert equal $outcome.exit 0
tg sandbox destroy --wait $sandbox
