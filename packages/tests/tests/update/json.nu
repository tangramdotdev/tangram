use ../../util/test.nu *

# The json flag prints updates as structured data.

let local = server spawn

let a1 = artifact { tangram.ts: 'export default function () { return "a1"; }' }
tg tag -p a/1.0.0 $a1

let root = artifact {
	tangram.ts: 'import a from "a/^1";'
}
tg checkin $root | referent node

let a2 = artifact { tangram.ts: 'export default function () { return "a2"; }' }
tg tag -p a/1.1.0 $a2
tg index --database

let outdated = do --env { cd $root; tg outdated . --json } | from json
assert equal $outdated.0.current "a/1.0.0"
assert equal $outdated.0.latest "a/1.1.0"
assert equal $outdated.0.referrer {path: "tangram.ts"}

let output = do --env { cd $root; tg update . --json } | complete
success $output

let updates = $output.stdout | from json
assert equal ($updates | length) 1 "there should be one update"
assert equal $updates.0.old "a/1.0.0" "the old tag should be reported"
assert equal $updates.0.new "a/1.1.0" "the new tag should be reported"
assert equal $updates.0.pattern "a/^1" "the pattern should be reported"
assert equal $updates.0.referrer $outdated.0.referrer
