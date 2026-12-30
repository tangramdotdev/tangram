use ../../util/test.nu *

# Continue through a tag and its containing groups.
let local = server spawn
let team = tg group create team | from json
let project = tg group create team/project | from json
let file = tg put 'tg.file("tagged")' | referent node
tg tag put team/project/latest $file | ignore
let tag = tg tag get team/project/latest | from json
tg index
assert equal (tg ancestors $project.id --json | from json) [[$team.id]]
assert equal (tg ancestors $tag.id --until group --json | from json) [[$project.id]]
let paths = tg ancestors $file --after $tag.id --json | from json
assert equal $paths [[$project.id $tag.id] [$team.id $project.id $tag.id]]
