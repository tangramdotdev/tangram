use ../../util/test.nu *

let local = server spawn
let file = tg put 'tg.file("shared")' | referent node
let first = tg put ('tg.directory({ "a": ' + $file + ' })') | referent node
let second = tg put ('tg.directory({ "b": ' + $file + ' })') | referent node
let root = tg put ('tg.directory({ "left": ' + $first + ', "right": ' + $second + ' })') | referent node
tg tag put top $root
tg index

# Count edges from the target and resume between siblings at the depth boundary.
let parents = [$first $second] | sort
assert equal (tg ancestors $file -D 0 --json | from json) []
let page = tg ancestors $file --depth 1 --limit 1 --raw | from json
assert equal $page.paths [[$parents.0]]
assert equal $page.next [$parents.0]
assert equal (tg ancestors $file --depth 1 --after $parents.0 --json | from json) [[$parents.1]]
assert equal (tg ancestors $file --depth 2 --limit 1 --all --json | from json) [[$parents.0] [$root $parents.0] [$parents.1] [$root $parents.1]]
failure (tg ancestors $file --depth 1 --after $"($root),($parents.0)" | complete)

# A depth cutoff must not turn a nonmatching path into a match.
assert equal (tg ancestors $file --depth 2 --until tag --json | from json) []
assert equal (tg ancestors $file --depth 3 --until tag --json | from json | length) 2

# Follow every path when the depth is unlimited.
assert equal (tg ancestors $file -D inf --all --json) (tg ancestors $file --all --json)
