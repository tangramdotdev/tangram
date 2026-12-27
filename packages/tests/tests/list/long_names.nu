use ../../util/test.nu *

# Siblings with long common prefixes retain their version order across pages in either direction.
let local = server spawn
let prefix = 1..150 | each { 'a' } | str join
let file = tg put 'tg.file("contents")' | referent node
for version in [10 1 2] {
	tg tag put $"($prefix)($version)" $file
}
let expected = [1 2 10] | each { |version| $"($prefix)($version)" }
let args = [list --local --limit 1 --all --no-users]
assert equal (tg ...$args | from json | get specifier) $expected
assert equal (tg ...$args --reverse | from json | get specifier) ($expected | reverse)
