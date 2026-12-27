use ../../util/test.nu *

# A process that starts before its spawn learns that the scheduler accepted it waits for the command objects that are still in transit.
let remote = server spawn --name remote --config { checkpoints: true }
let local = server spawn --name local --config {
	remotes: { entries: { default: { url: $remote.url } } },
}
let path = artifact { tangram.ts: 'export default () => "hello"' }
let file = tg --url $local.url checkin ($path | path join tangram.ts) | str trim

# Hold the command's executable in transit, and hold the spawn after the scheduler enqueues the sandbox.
let store = checkpoint watch sync.get.store.object --url $remote.url --params { id: $file }
let enqueued = checkpoint watch scheduler.sandbox.enqueued --url $remote.url
let request = checkpoint watch sync.service.request.retain --url $remote.url --params { node: $file }
let build = job spawn {
	let job_id = job id
	timeout 40s tg --url $local.url build --remote $path | complete | job send --tag $job_id 0
}
checkpoint wait $store | ignore
checkpoint wait $enqueued | ignore

# The process asks for the executable while it is in transit, and finishes once it arrives.
checkpoint wait $request | ignore
checkpoint unwatch $request
checkpoint unwatch $store
checkpoint unwatch $enqueued
let output = job recv --tag $build --timeout 50sec
success $output 'the process should wait for its executable to arrive'
assert equal ($output.stdout | from json) hello
