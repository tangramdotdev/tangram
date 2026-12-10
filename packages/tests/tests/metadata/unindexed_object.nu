use ../../util/test.nu *

# Object metadata for an object whose subtree is not indexed reports only the node.

let local = server spawn

# Put a directory whose child is absent, so that its subtree cannot be indexed.
let child = 'fil_01' + ('0' | fill --alignment right --character '0' --width 51) + '0'
let id = { entries: { a: $child } } | to json --raw | tg object put --no-tokens --bytes --kind directory
tg index

let metadata = tg object metadata $id | from json
assert equal ($metadata | columns) [node] "the subtree should be absent"
assert ($metadata.node.size > 0) "the node size should not be zero"
