use ../../util/test.nu *

# Running tg check and tg checkin on the same package keeps separate watches for each option set without evicting each other.

let local = server spawn

let path = artifact {
	tangram.ts: '
		import { value } from "./dep.tg.ts";
		export default () => value;
	'
	"dep.tg.ts": 'export const value = "hello";'
}

# Run tg checkin, then tg check, then tg checkin again.
let first = tg checkin --no-tokens $path | referent node
let initial_watches = tg watch ls $path | from json
assert equal ($initial_watches | length) 1
let checkin_watch_id = $initial_watches.0.id

success (tg check $path | complete)

# tg check should not evict the default checkin watch.
let watches_after_check = tg watch ls $path | from json
assert ($watches_after_check | any { |watch| $watch.id == $checkin_watch_id }) "tg check should not evict the default checkin watch"

let second = tg checkin --no-tokens $path | referent node
assert equal $second $first
let watches_after_second = tg watch ls $path | from json
assert ($watches_after_second | any { |watch| $watch.id == $checkin_watch_id }) "the default checkin watch id should be preserved"
