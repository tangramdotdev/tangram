use ../../util/test.nu *

# The same dependency pattern in two files has two referrers.
let local = server spawn
let first = artifact { tangram.ts: 'export default () => 1;' }
tg tag -p dep/1.0.0 $first
let root = artifact {
	tangram.ts: 'import dep from "dep/^1"; import other from "./other.tg.ts"; export default () => dep() + other();'
	other.tg.ts: 'import dep from "dep/^1"; export default () => dep();'
}
cd $root
tg checkin . | ignore
let second = artifact { tangram.ts: 'export default () => 2;' }
tg tag -p dep/1.1.0 $second
tg index --database

let outdated = tg outdated --columns referrer,current --json . | from json
assert equal ($outdated | each { $in.referrer.path } | sort) [other.tg.ts tangram.ts]
let updates = tg update --columns referrer,pattern --json . | from json
assert equal ($updates | each { $in.referrer.path } | sort) [other.tg.ts tangram.ts]
for update in $updates {
	assert equal ($update | columns) [referrer pattern]
	assert equal $update.pattern "dep/^1"
}
