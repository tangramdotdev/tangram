use ../../util/test.nu *

# Every pair of directories shares both directories below it. None leads to a process.
let local = server spawn --config { verification: { permissions: { max_ancestor_visits: 64 } } }
let file = tg put 'tg.file("shared")' | referent node
mut left = $file
mut right = $file
for _ in 1..12 {
	let entries = $left + ', "b": ' + $right
	$left = (tg put ('tg.directory({ "left": ' + $entries + ' })') | referent node)
	$right = (tg put ('tg.directory({ "right": ' + $entries + ' })') | referent node)
}
tg index

# The search can rule out all the branches in one page by reusing completed misses.
let result = tg ancestors $file --until process --raw | from json
assert equal $result.paths []
assert equal $result.next? null
