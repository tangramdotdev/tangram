use ../../util/test.nu *

# A watched checkin with the sentinel barrier returns a file's new contents once the watch has applied the event for its rewrite.

let local = server spawn --config {
	advanced: {
		checkpoints: true
	}
	watch: {
		barrier: {
			kind: 'sentinel'
			settle: 0.01
		}
	}
}

let path = artifact {
	"a.txt": 'v0'
}
let initial = tg checkin --no-tokens --watch $path | referent node
assert equal (tg read $'($initial)?get=a.txt') 'v0'

# Rewrite the file and wait until the watch applies the event.
let file = $path | path join a.txt
let event = checkpoint watch watch.event --params { path: $file }
'v1' | save --force $file
checkpoint wait $event | ignore
checkpoint unwatch $event

# The watched checkin must return the id of a cold checkin.
let watched = tg checkin --no-tokens --watch $path | referent node
let cold = tg checkin --no-tokens --no-watch $path | referent node
assert equal $watched $cold "the watched checkin should equal a cold checkin"
assert equal (tg read $'($watched)?get=a.txt') 'v1'
