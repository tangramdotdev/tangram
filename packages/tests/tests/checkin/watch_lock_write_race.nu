use ../../util/test.nu *

# A file added under the root between collection and the lock write is seen by the next watched checkin.

let local = server spawn --config {
	advanced: {
		checkpoints: true
	}
}

let dep1 = artifact { tangram.ts: '// a 1.0.0' }
tg tag -p a/1.0.0 $dep1
let dep2 = artifact { tangram.ts: '// a 1.1.0' }
tg tag -p a/1.1.0 $dep2

# Case 1: first watched checkin (creating the watch and writing the initial lockfile).
let path = artifact {
	tangram.ts: 'import a from "a/^1"; export default () => a;'
}

let lock_watch = checkpoint enable checkin.lock.write --params { path: $path }
let checkin = job spawn {
	let job_id = job id
	let output = tg checkin --no-tokens --watch $path | complete
	$output | job send --tag $job_id 0
}
checkpoint wait $lock_watch | ignore

# Create a new file under the root before the lockfile is written.
'added during first lock write' | save ($path | path join added1.txt)

checkpoint continue $lock_watch
checkpoint disable $lock_watch
let output = job recv --tag $checkin --timeout 10sec
success $output

let watched = tg checkin --no-tokens --watch $path | referent node
let cold = tg checkin --no-tokens --no-watch $path | referent node
assert equal $watched $cold "the next watched checkin must see the file added before the initial lock write"
assert equal (tg read $'($watched)?get=added1.txt') 'added during first lock write'

# Case 2: existing watch updating its lockfile via --update.
let dep3 = artifact { tangram.ts: '// a 1.2.0' }
tg tag -p a/1.2.0 $dep3

let lock_watch = checkpoint enable checkin.lock.write --params { path: $path }
let checkin = job spawn {
	let job_id = job id
	let output = tg checkin --no-tokens --watch $path --update a | complete
	$output | job send --tag $job_id 0
}
checkpoint wait $lock_watch | ignore

# Create another file under the root before the updated lockfile is written.
'added during update lock write' | save ($path | path join added2.txt)

checkpoint continue $lock_watch
checkpoint disable $lock_watch
job recv --tag $checkin --timeout 10sec | ignore

let watched = tg checkin --no-tokens --watch $path | referent node
let cold = tg checkin --no-tokens --no-watch $path | referent node
assert equal $watched $cold "the next watched checkin must see the file added before the lock update"
assert equal (tg read $'($watched)?get=added2.txt') 'added during update lock write'

# Case 3: repeated checkins on an idle tree after an edit never fail with "files were modified during checkin".
'import a from "a/^1"; export default () => [a, "edited"];' | save --force ($path | path join tangram.ts)
let expected = tg checkin --no-tokens --no-watch $path | referent node
for _ in 1..5 {
	let output = tg checkin --no-tokens --watch $path | complete
	success $output "an idle watched checkin must not fail with files were modified during checkin"
	assert equal ($output.stdout | referent node) $expected
}
