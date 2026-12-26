use ../../util/test.nu *

# The position and length flags window a process's children list.

let local = server spawn --name local --config { checkpoints: true }

let path = artifact {
	tangram.ts: '
		export function a() { return "a"; }
		export function b() { return "b"; }
		export function c() { return "c"; }
		export default async function () {
			await tg.build(a).named("a");
			await tg.build(a).named("duplicate");
			await tg.build(b).named("b");
			await tg.build(c).named("c");
			return "done";
		}
	'
}
let watch = tg checkpoint watch runner.process.control.linger.finished | from json | get watch
let build = tg build --detach --raw $path | from json
tg wait $build.process

# Process records omit children even after the process has finished.
assert not ('children' in (tg process get $build.process | from json))
assert not ('children' in (tg process get --raw $build.process | from json | get data))
failure (tg process get --fields children $build.process | complete)

let all = tg process children --all-columns $build.process | from json
assert equal ($all | child_names) [a b c] "the children should be in spawn order"

# The raw stream retains each chunk and its absolute position.
let chunks = tg process children --raw --size 1 $build.process | lines | each { from json }
assert equal $chunks.position [0 1 2]
let children = $chunks.data | flatten
assert equal ($children | get process.node) $all.id
assert equal ($children | get process.name) $all.name
assert equal ($children | reject process) ($all | reject id name)
assert equal (tg process children $build.process | from json | get id) $all.id

# Select streamed columns without changing the order of the children.
let selected = tg process children --size 1 --columns name,id $build.process | from json
assert equal ($selected | columns) [name id]
assert equal ($selected | child_names) [a b c]
assert equal ($selected | get id) ($all | get id)
let table = tg process children --columns name,id $build.process --table | lines
assert equal ($table | get 1 | split row "│" | str trim | compact --empty) [NAME ID]
assert equal ($table | get 3 | split row "│" | get 1 | str trim) a

let chunked = tg process children --all-columns --size 1 $build.process | from json
assert equal ($chunked | child_names) [a b c] "chunking should preserve spawn order"

let first = tg process children --all-columns --length 1 $build.process | from json
assert equal ($first | child_names) [a] "the length flag should limit the list"

let rest = tg process children --all-columns --position 1 $build.process | from json
assert equal ($rest | child_names) [b c] "the position flag should skip the beginning of the list"

let middle = tg process children --all-columns --position 1 --length 1 $build.process | from json
assert equal ($middle | child_names) [b] "the position and length flags should combine"

let tail = tg process children --all-columns --position=end.-2 --size 1 $build.process | from json
assert equal ($tail | child_names) [b c] "end-relative positions should work across chunks"

# End-relative reads report absolute positions for every source.
tg wait $build.process | ignore
tg index
let process = $build.process | split row '?' | first
let socket = $local.url | str replace 'http+unix://' '' | url decode | path expand
let output = http get --raw --headers { Accept: 'text/event-stream' } --max-time 10sec --unix-socket $socket $'http://localhost/processes/($process)/children?position=end.-2&size=1'
let chunks = $output | lines | where { $in starts-with 'data: ' } | each { str substring 6.. | from json }
assert equal ($chunks | get position) [1 2]

tg checkpoint unwatch runner.process.control.linger.finished $watch

def child_names [] {
	get name.custom
}
