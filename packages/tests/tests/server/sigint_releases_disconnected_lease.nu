use ../../util/test.nu *

# A client disconnect during graceful shutdown must still release its process lease.
let local = server spawn --name local --config {
	advanced: { checkpoints: true },
}
let path = artifact {
	tangram.ts: '
		export default async function () {
			console.log("ready");
			await tg.sleep(300);
		}
	',
}

# Start a build and wait until its wait guard attaches and the process runs.
let watch = tg checkpoint watch process.wait.attach | from json | get watch
let build = job spawn {
	let id = job id
	tg build $path | complete | job send --tag $id 0
}
let hit = tg checkpoint wait process.wait.attach $watch | from json
tg checkpoint unwatch process.wait.attach $watch
success (timeout 30s tg log --no-timeout --length 6 $hit.params.process | complete) 'the build must start'

# Stop accepting requests while the build client remains connected.
let shutdown = checkpoint watch server.shutdown
let server_pid = server_pid $local.directory
kill --signal 2 $server_pid
checkpoint wait $shutdown | ignore

# The attached client must disconnect while the server is still paused in shutdown.
failure (job recv --tag $build --timeout 30sec)
checkpoint unwatch $shutdown
let output = ^tangram_tests_supervisor wait --directory $local.supervisor --timeout 10 | complete
success $output 'the server must shut down after the build disconnects'
assert equal ($output.stdout | str trim | into int) 0 'the server must exit successfully'
