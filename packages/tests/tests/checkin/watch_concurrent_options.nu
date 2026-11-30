use ../../util/test.nu *

# Concurrent checkins with different options create independent watches without evicting each other.

let local = server spawn --config {
	advanced: {
		checkpoints: true
	}
}

let dependency_path = artifact { tangram.ts: '// a 1.0.0' }
tg tag -p a/1.0.0 $dependency_path

let path = artifact {
	tangram.ts: 'import a from "a/*";'
}
let initial_solved = tg checkin --no-tokens $path --watch --no-checkout-pointers --no-lock | referent node

def checkin_background [path: path] {
	job spawn {
		let job_id = job id
		let output = tg checkin --no-tokens $path --watch --no-checkout-pointers --no-lock | complete
		$output | job send --tag $job_id 0
	}
}

# Hold a solved checkin after it snapshots the solved watch.
let snapshot_watch = (
	tg checkpoint watch checkin.watch.snapshot --params '{"solve":true,"updates":""}'
	| from json
	| get watch
)
let solved_checkin = checkin_background $path
tg checkpoint wait checkin.watch.snapshot $snapshot_watch 0 | ignore

# Run a concurrent no-solve checkin, which gets its own watch without disturbing the solved watch.
let unsolved = tg checkin --no-tokens $path --watch --no-checkout-pointers --no-lock --no-solve | referent node
tg checkpoint continue checkin.watch.snapshot $snapshot_watch 0
tg checkpoint unwatch checkin.watch.snapshot $snapshot_watch
let solved_output = job recv --tag $solved_checkin --timeout 10sec
success $solved_output "the solved checkin should succeed alongside a concurrent no-solve checkin"
assert equal ($solved_output.stdout | referent node) $initial_solved

# Both watches exist at the path with distinct ids.
let watches = tg watch list $path | from json
assert equal ($watches | length) 2 "both option sets should keep their watches"

# Both option sets return the expected artifacts.
let watched_unsolved = tg checkin --no-tokens $path --watch --no-checkout-pointers --no-lock --no-solve | referent node
let cold_unsolved = tg checkin --no-watch --no-tokens $path --no-checkout-pointers --no-lock --no-solve | referent node
assert equal $unsolved $cold_unsolved "the concurrent no-solve checkin should match a cold checkin"
assert equal $watched_unsolved $cold_unsolved "the no-solve watch should preserve no-solve state"

let watched_solved = tg checkin --no-tokens $path --watch --no-checkout-pointers --no-lock | referent node
let cold_solved = tg checkin --no-watch --no-tokens $path --no-checkout-pointers --no-lock | referent node
assert equal $watched_solved $cold_solved "the solved watch should preserve solved state"
