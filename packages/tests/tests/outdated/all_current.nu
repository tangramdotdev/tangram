use ../../util/test.nu *

# Outdated prints nothing when every dependency is on its latest version.

let local = server spawn

let dep = artifact { tangram.ts: 'export default function () { return "dep"; }' }
tg tag -p dep/1.0.0 $dep

let root = artifact {
	tangram.ts: 'import dep from "dep/^1";'
}
tg checkin --no-tokens $root | referent node

let output = do --env { cd $root; tg outdated --table . } | complete
success $output
assert equal $output.stdout "" "outdated should print nothing"
