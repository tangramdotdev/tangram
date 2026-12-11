use ../../util/test.nu *

# SIGINT waits for running processes and their final index writes with and without durable queues.

for durable in [false true] {
	let local = server spawn --config {
		advanced: { checkpoints: true },
		indexer: { archive_queue: { durable: $durable }, index_queue: { durable: $durable } },
		scheduler: { durable: $durable },
	}

	# Create a FIFO, so that the process's read blocks until the test writes to it.
	let directory = mktemp --directory
	let release = $directory | path join release
	mkfifo $release
	let module = '
		export default async () => {
			await tg.host.readFile(RELEASE);
			return tg.file("late output");
		};
	' | str replace 'RELEASE' ($release | to json --raw)
	let path = artifact { tangram.ts: $module }

	# Spawn a process that blocks reading the FIFO in its mount, and wait for it to start.
	let id = checkin push $local $path
	let process = tg --url $local.url spawn --sandbox --mount $'($directory):($directory)' --no-tokens --verbose $id | from json | get process
	tg --url $local.url process status --until started $process | ignore

	# Send SIGINT to the server, wait for its shutdown to stop the runner, and then let the shutdown continue.
	let watch = tg --url $local.url checkpoint watch server.shutdown | from json | get watch
	let pid = server_pid $local.directory
	^kill -INT $pid
	tg --url $local.url checkpoint wait server.shutdown $watch | ignore
	tg --url $local.url checkpoint unwatch server.shutdown $watch

	# Release the process by writing to the FIFO, which blocks until the process opens it. The server must exit once the process finishes.
	^sh -c 'printf release > "$1"' _ $release
	wait_for_exit --timeout 30sec $pid "the server must exit after the process finishes"

	# The process must have successfully stored its output after shutdown began.
	let server = server start $local
	let outcome = tg --url $local.url wait $process | from json
	assert equal $outcome.exit 0 "the process must finish successfully during shutdown"
	let output = tg --url $local.url cat $outcome.output.value
	assert equal $output 'late output' "the output must survive shutdown"
	server stop $local
}
