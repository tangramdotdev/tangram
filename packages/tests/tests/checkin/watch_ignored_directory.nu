use ../../util/test.nu *

# Writes inside an ignored directory do not fail or invalidate a watched checkin, and editing an ignore file re-evaluates the affected directory.

let local = server spawn --config {
	advanced: {
		checkpoints: true
	}
}

let path = artifact {
	".gitignore": "target/\n"
	"a.txt": 'alpha'
	target: {
		debug: {
			"old.o": 'old'
		}
	}
}
let first = tg checkin --no-tokens --watch $path | referent node

# Hold a watched checkin after snapshotting the watch while writing and deleting files in the ignored directory.
let snapshot_watch = tg checkpoint watch checkin.watch.snapshot | from json | get watch
let checkin = job spawn {
	let job_id = job id
	let output = tg checkin --no-tokens --watch $path | complete
	$output | job send --tag $job_id 0
}
tg checkpoint wait checkin.watch.snapshot $snapshot_watch 0 | ignore

for i in 0..20 {
	let file = $path | path join target debug $"obj_($i).o"
	$"data ($i)" | save --force $file
}
rm ($path | path join target debug obj_0.o)

tg checkpoint continue checkin.watch.snapshot $snapshot_watch 0
tg checkpoint unwatch checkin.watch.snapshot $snapshot_watch
let output = job recv --tag $checkin --timeout 10sec
success $output "writes in an ignored directory should not fail a concurrent watched checkin"
assert equal ($output.stdout | referent node) $first

# Editing .gitignore to unignore target/ causes the next watched checkin to include target/.
let gitignore = $path | path join '.gitignore'
let event = checkpoint watch watch.event --params { path: $gitignore }
"" | save --force $gitignore
checkpoint wait $event | ignore
checkpoint unwatch $event

let after = tg checkin --no-tokens --watch $path | referent node
let cold = tg checkin --no-tokens --no-watch $path | referent node
assert ($after != $first) "unignoring target/ should change the artifact"
assert equal $after $cold "the watched checkin after editing .gitignore should match a cold checkin"

# Editing .gitignore back to ignore target/ evicts the previously cached nested subtree.
"target/" | save --force $gitignore
let reignored = tg checkin --no-tokens --watch $path | referent node
let reignored_cold = tg checkin --no-tokens --no-watch $path | referent node
assert equal $reignored $reignored_cold "re-ignoring a previously cached directory should match a cold checkin"
assert equal $reignored $first "re-ignoring target/ should restore the original artifact"
