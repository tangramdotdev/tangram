use ../../util/test.nu *

# Page through a shared file's parents without skipping or repeating a directory.
let local = server spawn --cloud
let file = tg put 'tg.file("shared")' | referent node
let directories = 0..39 | each {|i|
	tg put ('tg.directory({ "' + ($i | into string) + '": tg.file("shared") })') | referent node
} | sort
tg index
let paths = tg ancestors $file --until directory --limit 7 --all --json | from json
assert equal $paths ($directories | each {|directory| [$directory] })

# Exhaust the same branches when none of them leads to a process.
assert equal (tg ancestors $file --until process --json | from json) []
