use ../../util/test.nu *

# A finished process stores a log blob only when its log is nonempty, and leaves log null when empty.

let local = server spawn --name local

let empty_path = artifact {
	tangram.ts: r#'
		export default function () {}
	'#
}
let empty_id = tg build --no-tokens --detach $empty_path | referent node
tg wait $empty_id
tg index

let empty_process = tg get $empty_id | from json
assert equal $empty_process.log? null
let empty_log = timeout 10 tg log --no-timeout $empty_id | complete
success $empty_log
assert equal $empty_log.stdout ""
assert equal $empty_log.stderr ""

let nonempty_path = artifact {
	tangram.ts: r#'
		export default function () {
			console.log("hello");
		}
	'#
}
let nonempty_id = tg build --no-tokens --detach $nonempty_path | referent node
tg wait $nonempty_id
tg index

let nonempty_process = tg get $nonempty_id | from json
assert ($nonempty_process.log? | is-not-empty)
let nonempty_log = timeout 10 tg log --no-timeout $nonempty_id | complete
success $nonempty_log
assert equal $nonempty_log.stdout "hello\n"
assert equal $nonempty_log.stderr ""
