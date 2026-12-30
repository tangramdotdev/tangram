use ../../util/test.nu *

# Cancelling one of two leases on a deduplicated process leaves it running, and cancelling the last lease cancels it.

let local = server spawn --config { checkpoints: true }

let path = artifact {
	tangram.ts: '
		export default async function () {
			while (true) {
				await tg.sleep(1);
			}
		}
	'
}

# Wait for the first build to start and become available to the second build's cache lookup.
let first = tg build --detach --raw $path | from json
tg process status --until started $first.process | ignore
tg index

# The watch holds any published acquire lease response, so the second build returns only when the runner acquires the cached process lease directly.
let watch = tg checkpoint watch process.control.response.publish --params '{"kind":"acquire_lease"}' | from json | get watch
let second = timeout 10s tg build --detach --raw $path | complete
tg checkpoint unwatch process.control.response.publish $watch
success $second "the runner should acquire the cached process lease directly"
let second = $second.stdout | from json
assert equal $second.process $first.process "the builds should deduplicate to one process"
assert ($second.lease != $first.lease) "each build should hold its own lease"

# Cancelling the first lease leaves the process running.
tg cancel $first.process $first.lease
assert equal (tg process status --timeout 0 $first.process | from json | get status) ["started"] "the process should still be running"

# Cancelling the last lease cancels the process.
tg cancel $second.process $second.lease
let output = tg output $second.process | complete
failure $output
snapshot --normalize $output.stderr '
	error an error occurred
	-> failed to get the process output
	   id = pcs_0000000000000000000000000000
	-> failed to run the process
	   process = pcs_0000000000000000000000000000
	-> the process was canceled

'
