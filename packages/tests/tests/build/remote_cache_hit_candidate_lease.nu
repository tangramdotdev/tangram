use ../../util/test.nu *

# Releasing a candidate's lease after selecting a remote cache hit does not
# cancel the candidate while another caller holds a lease on it.
#
# The first caller starts a local candidate and finds the completed process on
# the remote. The second caller then acquires a lease on the local candidate
# before the first caller releases its lease.
#
# Regression test for f347184b (#838).

let remote = server spawn --name remote
let remote_primary = server spawn --name remote-primary
tg remote put default $remote.url

let shared = artifact {
	tangram.ts: '
		export default function () {
			return tg.directory({ "result.txt": tg.file("shared result") });
		}
	'
}

# Build the shared module on the primary and push only that process.
let shared_process = tg build --detach --no-tokens $shared | referent node
tg wait $shared_process
tg index
tg push --eager --process-output-objects --process-children $shared_process

let wrapper_typescript = [
	$'import shared from "shared" with { source: "($shared)" };'
	'export default async function (_name: string) {'
	'	let process = await tg.build(shared).spawn().connection("run");'
	'	await process.output();'
	'	return process.id;'
	'}'
] | str join "\n"
let wrapper = artifact { tangram.ts: $wrapper_typescript }

# Create a local candidate without the default delay, during which the remote cache hit would be found first and no candidate would be created.
let local_fresh = server spawn --name local-fresh --config {
	advanced: {
		checkpoints: true,
	},
	process: { spawn: { create_delay: 0 } },
}
tg remote put default $remote.url

def build_background [path: string, name: string] {
	job spawn {
		let job_id = job id
		let output = tg build $path --arg-string $name | complete
		$output | job send --tag $job_id 0
	}
}

let cancel_watch = (
	tg checkpoint watch process.spawn.candidate.cancel
	| from json
	| get watch
)
let cancelled_watch = (
	tg checkpoint watch process.spawn.candidate.cancelled
	| from json
	| get watch
)
let start_watch = (
	tg checkpoint watch runner.process.start
	| from json
	| get watch
)

# Start the first wrapper, then hold its local shared candidate before execution.
let first = build_background $wrapper first
tg checkpoint wait runner.process.start $start_watch | ignore
tg checkpoint continue runner.process.start $start_watch 0
tg checkpoint wait runner.process.start $start_watch | ignore

# Hold the first caller immediately before it releases the candidate's lease.
let cancel = tg checkpoint wait process.spawn.candidate.cancel $cancel_watch | from json
let acquire_watch = (
	tg checkpoint watch process.spawn.cached.lease.acquire --params ({ process: $cancel.params.process } | to json --raw)
	| from json
	| get watch
)

# Start the second wrapper and let it acquire a lease on the local candidate.
let second = build_background $wrapper second
tg checkpoint wait runner.process.start $start_watch --after 1 | ignore
tg checkpoint continue runner.process.start $start_watch 2
let acquire = tg checkpoint wait process.spawn.cached.lease.acquire $acquire_watch | from json
assert equal $acquire.params.process $cancel.params.process

# Release the first lease, then start the candidate while the second lease remains.
tg checkpoint continue process.spawn.candidate.cancel $cancel_watch 0
tg checkpoint wait process.spawn.candidate.cancelled $cancelled_watch | ignore
tg checkpoint continue process.spawn.candidate.cancelled $cancelled_watch 0
tg checkpoint continue process.spawn.cached.lease.acquire $acquire_watch 0
tg checkpoint continue runner.process.start $start_watch 1
tg checkpoint unwatch process.spawn.cached.lease.acquire $acquire_watch
tg checkpoint unwatch process.spawn.candidate.cancel $cancel_watch
tg checkpoint unwatch process.spawn.candidate.cancelled $cancelled_watch
tg checkpoint unwatch runner.process.start $start_watch

for build in [$first $second] {
	let output = try { job recv --tag $build --timeout 30sec } catch { null }
	if $output == null {
		error make { msg: 'the build did not complete' }
	}
	success $output
	let expected = if $build == $first {
		$shared_process
	} else {
		$cancel.params.process
	}
	assert equal ($output.stdout | from json) $expected "each caller should finish with its selected process"
}
