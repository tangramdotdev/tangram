use ../../util/test.nu *

# An eager pull of a shared output must find an authorized process and transfer its children.
let root = random chars
let remote = server spawn --name remote --now '2026-01-01T00:00:00Z' --config {
	authentication: { root: { token: $root }, users: { providers: { insecure: true } } }
}
let alice = tg --url $remote.url login --raw --name alice | from json
let path = artifact {
	tangram.ts: '
		export const first = () => tg.directory({ file: tg.file("shared") });
		export const second = () => tg.directory({ file: tg.file("shared") });
	'
}
let processes = [first second] | each {|name|
	let process = tg --url $remote.url --token $root build --detach $'($path)#($name)' | referent node
	tg --url $remote.url --token $root wait $process | ignore
	tg --url $remote.url --token $root grant $alice.user.id process_node $process | ignore
	$process
} | sort
let directory = tg --url $remote.url --token $root process output $processes.0 --json | from json | get value | referent node
let file = tg --url $remote.url --token $root object children $directory | from json | first | referent node
tg --url $remote.url --token $root index

let local = server spawn --name local --config {
	remotes: { entries: { default: { token: $alice.token, url: $remote.url } } }
}
for process in $processes {
	success (tg get $process | complete)
}
tg index
advance_time $remote 2hr
failure (tg pull --eager $directory | complete)
failure (tg get --local $file | complete)

# Only the last path now grants Alice access to the directory.
tg --url $remote.url --token $root grant $alice.user.id process_node_output_objects $processes.1 | ignore
tg --url $remote.url --token $root index
advance_time $remote 2hr
success (tg pull --eager $directory | complete)
server stop $remote
assert equal (tg read $file) shared
