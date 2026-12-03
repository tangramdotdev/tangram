use ../../util/test.nu *

# A watched checkin with a lock of a module that imports its sibling .tg.lock file, which is not a Tangram lock, as a file reflects an edit to that file.

let local = server spawn

let path = artifact {
	main.tg.ts: '
		import "./main.tg.lock" with { type: "file" };
	'
	main.tg.lock: 'a'
}
let module_path = $path | path join main.tg.ts
let data_path = $path | path join main.tg.lock
tg checkin --no-tokens --watch $module_path | ignore

# Edit the imported file and synchronously deliver its event.
'b' | save --force $data_path
tg watch touch $module_path $data_path

let cold = tg checkin --no-tokens --no-watch $module_path | referent node
let watched = tg checkin --no-tokens --watch $module_path | referent node
assert equal $watched $cold "the watched checkin should reflect the edit"
assert equal (open --raw $data_path) 'b' "the checkins should leave the imported file unchanged"
