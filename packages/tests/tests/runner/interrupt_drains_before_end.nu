use ../../util/test.nu *

# A runner on another server that is interrupted keeps its control stream open while its running process finishes, and only then tells the scheduler that it shut down, so that the scheduler does not end the running process's boot.

let root_token = random chars
let remote = server spawn --name remote --config {
	advanced: { checkpoints: true },
	authentication: { root: { token: $root_token } },
	indexer: { archive_queue: { durable: true }, id: 'idx_0000000000000000000000000000', index_queue: { durable: true } },
	roles: [api indexer scheduler],
	scheduler: { durable: true },
}
let created = tg --url $remote.url --token $root_token runner create | from json
let runner = server spawn --name runner --config {
	remotes: { default: { token: $created.token.string, trusted: true, url: $remote.url } },
	runner: { heartbeat_interval: 0.1, id: $created.data.id, remote: default, token: $created.token.string },
}

# Create a module that blocks reading stdin until the test writes to it, then returns its output.
let module = '
	export default async () => {
		await tg.run(
			tg.command({
				args: ["-ec", "read -r line"],
				executable: "/bin/sh",
				host: tg.host.current,
			}),
			{ sandbox: false, stdin: "inherit" },
		);
		return "late output";
	};
'
let path = artifact { tangram.ts: $module }

# Run a process on the remote whose stdin is held open by a client-side FIFO, and wait for it to start.
let id = checkin push $remote $path --token $root_token
let directory = mktemp --directory
let release = $directory | path join release
let trigger = $directory | path join trigger
mkfifo $release
mkfifo $trigger
let attach = checkpoint watch process.wait.attach --token $root_token --url $remote.url
let writer = job spawn {
	sh -c 'exec 3> "$1"; read -r < "$2"; echo resume >&3; exec 3>&-' _ $release $trigger
}
let tangram = which tg | where type == external | get path | first
let run = job spawn {
	let job_id = job id
	let output = (
		sh -c 'exec "$1" --url "$2" --token "$3" run --sandbox --stdin inherit "$4" < "$5"' _ $tangram $remote.url $root_token $id $release
		| complete
	)
	$output | job send --tag $job_id 0
}
let hit = checkpoint wait $attach
let process = $hit.params.process
checkpoint continue $attach 0
checkpoint unwatch $attach
tg --url $remote.url --token $root_token process status --until started $process | ignore

# Interrupt the runner, and let two of its heartbeats reach the scheduler, so that the test continues past the point where a runner that ended its boot at the interrupt would have done so. The process is still running.
let heartbeat = checkpoint watch runner.control.heartbeat.received --params { runner: $created.data.id } --token $root_token --url $remote.url
kill --signal 2 $runner.pid
checkpoint pass $heartbeat | ignore
checkpoint pass $heartbeat | ignore
checkpoint unwatch $heartbeat
assert equal (tg --url $remote.url --token $root_token process status --timeout 0 $process | from json | get status) [started] "the scheduler should not end the running process's boot"

# Release the process. The runner exits once the process finishes, and the process keeps its real outcome.
success (timeout 30s sh -c 'echo go > "$1"' _ $trigger | complete) "the process should resume"
wait_for_exit --timeout 30sec $runner.pid "the runner should exit after the process finishes"
let run_output = job recv --tag $run --timeout 30sec
success $run_output "the process should finish successfully during the runner's shutdown"
let outcome = tg --url $remote.url --token $root_token wait $process | from json
assert equal $outcome.exit 0 "the process should finish successfully during the runner's shutdown"
assert equal $outcome.output 'late output' "the process's output should survive the runner's shutdown"
