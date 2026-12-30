use ../../util/test.nu *

let local = server spawn --config { verification: { permissions: { max_ancestor_visits: 1 } } }
let file = tg put 'tg.file("shared")' | referent node
let left = tg put ('tg.directory({ "a": ' + $file + ' })') | referent node
let right = tg put ('tg.directory({ "b": ' + $file + ' })') | referent node
let root = tg put ('tg.directory({ "left": ' + $left + ', "right": ' + $right + ' })') | referent node
tg tag put top $root
tg index

# Show the shared root on each branch and expand it only once.
let tree = tg tree --ancestors $file | ansi strip
assert equal ($tree | lines | first) $file
assert equal ($tree | lines | length) 6
assert equal ($tree | lines | where { $in ends-with $root } | length) 2
assert equal ($tree | lines | where { $in ends-with 'top' } | length) 1

# Either branch may discover the shared directory first.
let view = tg view --ancestors --mode inline --expand-objects $file | ansi strip
assert equal ($view | lines | first) $file
assert equal ($view | lines | length) 6
assert equal ($view | lines | where { $in ends-with $root } | length) 2
assert equal ($view | lines | where { $in ends-with 'top' } | length) 1

# Expand just the root in the interactive viewer by default.
let parents = tg tree --ancestors --depth 1 $file | ansi strip
assert equal ($parents | lines | length) 3
assert ($parents | str contains $left)
assert ($parents | str contains $right)
assert equal (tg view --ancestors --mode inline $file | ansi strip) $parents
assert equal (tg tree --ancestors --depth 0 $file | ansi strip | str trim) $file
