use ../../util/test.nu *

# Only the second of two cached processes grants Alice access to the shared output.
let root = random chars
let remote = server spawn --name remote --now '2026-01-01T00:00:00Z' --config {
	authentication: { root: { token: $root }, users: { providers: { insecure: true } } }
}
let alice = tg --url $remote.url login --raw --name alice | from json
let path = artifact {
	tangram.ts: '
		export const first = () => tg.file("shared");
		export const second = () => tg.file("shared");
	'
}
let processes = [first second] | each {|name|
	let process = tg --url $remote.url --token $root build --detach $'($path)#($name)' | referent node
	tg --url $remote.url --token $root wait $process | ignore
	$process
} | sort
let file = tg --url $remote.url --token $root process output $processes.0 --json | from json | get value | referent node
tg --url $remote.url --token $root grant $alice.user.id process_node $processes.0 | ignore
tg --url $remote.url --token $root grant $alice.user.id process_node $processes.1 | ignore
tg --url $remote.url --token $root grant $alice.user.id process_node_output_objects $processes.1 | ignore
tg --url $remote.url --token $root index

# With only one retry, the server stops after the first producer denies access.
let limited = server spawn --name limited --config {
	remotes: { entries: { default: { token: $alice.token, url: $remote.url } } }
	verification: { permissions: { max_ancestor_retries: 1 } }
}
for process in $processes {
	success (tg get $process | complete)
}
tg index
advance_time $remote 2hr
failure (tg get -r $file | complete)
failure (tg pull $file | complete)

let local = server spawn --name local --config {
	remotes: { entries: { default: { token: $alice.token, url: $remote.url } } }
}
for process in $processes {
	success (tg get $process | complete)
}
tg index
let paths = tg ancestors $file --until process --json | from json
assert equal $paths [[$processes.0] [$processes.1]]
failure (tg get --local $file | complete)

advance_time $remote 2hr
failure (tg --url $remote.url --token $alice.token get $'($file)?ancestors[0]=($processes.0)' | complete)
assert equal (tg get -r $file) (tg --url $remote.url --token $root get $file)
