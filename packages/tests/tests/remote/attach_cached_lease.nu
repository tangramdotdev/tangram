use ../../util/test.nu *

# A cache-only attach that selects the remote releases its lease on the local process.
let remote = server spawn --name remote --config { checkpoints: true }
let local = server spawn --name local --config { checkpoints: true }
let path = artifact {
	tangram.ts: '
		export default async () => {
			const child = await tg.spawn`read line`.stdin("pipe").sandbox();
			console.log("ready");
			await child.wait();
		};
	'
}

# Start the same build independently at both locations and keep each process running on its child's input.
def start_build [url: string] {
	let output = tg --url $url build --detach --raw $path | from json
	let id = $output.process | referent node
	timeout 10s tg --url $url log --no-timeout --length 6 $id | ignore
	tg --url $url index
	{ id: $id, lease: $output.lease }
}
let other = start_build $remote.url
let spawned = start_build $local.url
let id = $spawned.id
tg --url $local.url remote put default $remote.url

# Hold both cache lookups until the local lookup has acquired a lease.
let acquire = checkpoint watch process.spawn.cached.lease.acquire --params { process: $id } --url $local.url
let lookup = checkpoint watch process.spawn.cached.local --url $remote.url
let url = $local.url
let build = job spawn {
	let job = job id
	timeout 30s tg --url $url build --cached --detach --raw $path | complete | job send --tag $job 0
}
checkpoint wait $acquire | ignore
checkpoint wait $lookup | ignore
tg --url $local.url cancel $id $spawned.lease

# Let the remote win while the local cache lookup remains paused.
checkpoint unwatch $lookup
let output = job recv --tag $build --timeout 40sec
success $output
let selected = $output.stdout | from json
assert equal ($selected.process | referent node) $other.id
checkpoint unwatch $acquire

# The local process has no remaining leases and is canceled.
let outcome = timeout 10s tg --url $local.url wait $id | from json
assert equal $outcome.exit 1
tg --url $remote.url cancel $other.id $other.lease
tg --url $remote.url cancel $other.id $selected.lease
