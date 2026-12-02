use ../../util/test.nu *

# Ensure eager and lazy pushes succeed when the source is missing a child which is in the destination's store but not yet in its index.

def test [...args] {
	let remote = server spawn --cloud --name remote --config {
		advanced: { checkpoints: true },
	}
	let local = server spawn --name local --config {
		remotes: { default: { url: $remote.url } },
	}

	# Hold the remote's index writes.
	let batch_watch = (
		tg --url $remote.url checkpoint enable index.write
		| from json
		| get watch
	)

	# Put the child and the parent on the remote.
	let file = tg --url $remote.url put --no-tokens 'tg.file("hello")' | referent node
	let directory = tg --url $remote.url put --no-tokens 'tg.directory({ "hello.txt": tg.file("hello") })' | referent node
	tg --url $remote.url checkpoint wait index.write $batch_watch | ignore

	# Put the parent on the local server without the child.
	tg --url $remote.url get --bytes $directory | tg --url $local.url put --no-tokens --bytes --kind dir | referent node

	# Hold the local fallback before it awaits the queued index writes.
	let retry_watch = (
		tg --url $remote.url checkpoint enable sync.get.pending.index --params ({ id: $file } | to json)
		| from json
		| get watch
	)

	# Push the parent.
	let push = job spawn {
		let job_id = job id
		let output = tg --url $local.url push ...$args $directory | complete
		$output | job send --tag $job_id 0
	}

	# Release the retry and the pending index writes once the destination starts waiting.
	tg --url $remote.url checkpoint wait sync.get.pending.index $retry_watch | ignore
	tg --url $remote.url checkpoint disable sync.get.pending.index $retry_watch
	tg --url $remote.url checkpoint disable index.write $batch_watch

	let output = job recv --tag $push --timeout 30sec
	success $output
}

test "--eager"
test "--lazy"
