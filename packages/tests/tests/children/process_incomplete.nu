use ../../util/test.nu *

# A process's complete direct children list is available before its child processes are pulled.

let remote = server spawn --cloud --name remote
let local_source = server spawn --name local-source --config {
	remotes: { default: { url: $remote.url } },
}
let local = server spawn --name local --config {
	advanced: { checkpoints: true },
}
tg remote put default $remote.url

let path = artifact {
	tangram.ts: '
		export default async function () {
			await tg.build(child);
			return "parent";
		}
		export function child() { return "child"; }
	',
}
let process = tg --url $local_source.url build --detach $path | referent node
tg --url $local_source.url wait $process
tg --url $local_source.url push --process-children $process
tg --url $remote.url wait $process
let remote_children = tg --url $remote.url process children --all-columns --local $process | from json
assert equal ($remote_children | length) 1 "the remote process should have a child"

# Pause a pull after storing the process data but before the sync finishes.
let watch = (
	tg checkpoint watch sync.get.store.process --params ({ id: $process } | to json)
	| from json
	| get watch
)
let pull = job spawn {
	let job_id = job id
	let output = tg pull $process | complete
	$output | job send --tag $job_id 0
}
tg checkpoint wait sync.get.store.process $watch | ignore

# The direct children list is authoritative even though the child process was not pulled.
let children = tg process children --all-columns --local $process | from json
let child_id = $children.0.id
assert equal $child_id $remote_children.0.id "the local children list should match the remote"
assert equal $children.0.location? null "the indexed child has no routing hint"
failure (tg process get --local $child_id | complete) "the child process should not be present locally"
success (tg process get $child_id | complete) "the child process should still be readable from the remote"

# Complete the pull and confirm the direct children list remains available locally.
tg checkpoint continue sync.get.store.process $watch 0
tg checkpoint unwatch sync.get.store.process $watch
success (job recv --tag $pull --timeout 10sec)
let local_children = tg process children --all-columns --local $process | from json
assert equal ($local_children | get id) ($remote_children | get id) "the complete local children should be readable"
