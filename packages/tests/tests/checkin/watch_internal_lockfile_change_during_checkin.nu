use ../../util/test.nu *

# A watched checkin ignores the lockfile event caused by its own lock write.

let local = server spawn --config {
	advanced: {
		checkpoints: true
	}
}

let dependency_path = artifact {
	tangram.ts: '// a 1.0.0'
}
tg tag -p a/1.0.0 $dependency_path

let path = artifact {
	tangram.ts: 'import a from "a/^1";'
}
tg checkin --no-tokens $path --watch | ignore
let source_path = $path | path join tangram.ts
tg watch touch $path $source_path
tg checkin --no-tokens $path --watch | ignore

let dependency_path = artifact {
	tangram.ts: '// a 1.1.0'
}
tg tag -p a/1.1.0 $dependency_path

def update_background [path: path] {
	job spawn {
		let job_id = job id
		let output = tg checkin --no-tokens $path --watch --update a | complete
		$output | job send --tag $job_id 0
	}
}

def wait_for_checkpoint_or_update [watch: int, update: int] {
	let update_tag = $update
	let checkpoint = job spawn {
		let output = tg checkpoint wait checkin.watch.update $watch | complete
		{ checkpoint: $output } | job send --tag $update_tag 0
	}
	let result = try {
		job recv --tag $update --timeout 10sec
	} catch {
		try { job kill $checkpoint }
		error make { msg: 'timed out waiting for the update to reach the watch update checkpoint' }
	}
	if 'checkpoint' in $result {
		success $result.checkpoint
		return
	}
	try { job kill $checkpoint }
	success $result
	error make { msg: 'the update completed before updating the watch' }
}

# Hold the update after it writes the new lock but before it updates the watch.
let checkpoint_watch = (
	tg checkpoint watch checkin.watch.update --params '{"solve":true,"updates":"a"}'
	| from json
	| get watch
)
let update = update_background $path
wait_for_checkpoint_or_update $checkpoint_watch $update

# Synchronously deliver an extra notification for an unchanged source path.
tg watch touch $path $source_path

# Synchronously deliver the event caused by the internal lock write.
let lockfile_path = $path | path join tangram.lock
tg watch touch $path $lockfile_path

# The update must still be able to update the watch.
tg checkpoint continue checkin.watch.update $checkpoint_watch 0
tg checkpoint unwatch checkin.watch.update $checkpoint_watch
let output = job recv --tag $update --timeout 10sec
success $output

let dependency_path = artifact {
	tangram.ts: '// a 1.2.0'
}
tg tag -p a/1.2.0 $dependency_path

# Hold another update with its internal lock write pending.
let checkpoint_watch = (
	tg checkpoint watch checkin.watch.update --params '{"solve":true,"updates":"a"}'
	| from json
	| get watch
)
let update = update_background $path
wait_for_checkpoint_or_update $checkpoint_watch $update

# An external write during that window must not be mistaken for the internal write.
{ nodes: [] } | to json | save --force $lockfile_path
tg watch touch $path $lockfile_path

tg checkpoint continue checkin.watch.update $checkpoint_watch 0
tg checkpoint unwatch checkin.watch.update $checkpoint_watch
let output = job recv --tag $update --timeout 10sec
failure $output "the update should reject an external lockfile write"
