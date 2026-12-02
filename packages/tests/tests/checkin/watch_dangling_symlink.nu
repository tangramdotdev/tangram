use ../../util/test.nu *

# Retargeting a symlink (including a dangling symlink or a root symlink) is observed by the next watched checkin.

let local = server spawn --config {
	advanced: {
		checkpoints: true
	}
}

let path = artifact {
	"a.txt": 'alpha'
	link: (symlink 'nonexistent')
}
let first = tg checkin --no-tokens --watch $path | referent node
let cold_first = tg checkin --no-tokens --no-watch $path | referent node
assert equal $first $cold_first

# Retarget the dangling symlink to an existing file.
let link = $path | path join link
let event = checkpoint enable watch.event --params { path: $link }
ln -sf 'a.txt' $link
checkpoint wait $event | ignore
checkpoint disable $event

let second = tg checkin --no-tokens --watch $path | referent node
let cold_second = tg checkin --no-tokens --no-watch $path | referent node
assert ($second != $first)
assert equal $second $cold_second

# Retarget the symlink back to a dangling target.
let event = checkpoint enable watch.event --params { path: $link }
ln -sf 'still_nonexistent' $link
checkpoint wait $event | ignore
checkpoint disable $event

let third = tg checkin --no-tokens --watch $path | referent node
let cold_third = tg checkin --no-tokens --no-watch $path | referent node
assert ($third != $second)
assert equal $third $cold_third

# Watch a symlink directly as the checkin root and retarget it.
let root_dir = artifact {
	"x.txt": 'x'
}
let root_link = $root_dir | path join root_link
ln -s 'missing_target' $root_link
let root_first = tg checkin --no-tokens --watch --root $root_link | referent node
assert equal $root_first (tg checkin --no-tokens --no-watch --root $root_link | referent node)

let event = checkpoint enable watch.event --params { path: $root_link }
ln -sf 'x.txt' $root_link
checkpoint wait $event | ignore
checkpoint disable $event

let root_second = tg checkin --no-tokens --watch --root $root_link | referent node
let root_cold_second = tg checkin --no-tokens --no-watch --root $root_link | referent node
assert ($root_second != $root_first)
assert equal $root_second $root_cold_second
