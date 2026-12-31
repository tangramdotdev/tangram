use ../../util/test.nu *

# Process roots show the process hierarchy, including named children and caught failures.
let local = server spawn
let path = artifact {
	tangram.ts: '
		export default async function () {
			await tg.run(success).sandbox().named("prepare");
			try {
				await tg.run(failure).sandbox().stdout("log").named("validate");
			} catch {
				return "recovered";
			}
		}
		export function success() { return true; }
		export function failure() {
			console.log("validating");
			console.log("missing name");
			throw new Error("invalid manifest");
		}
	'
}

let id = tg run --detach --sandbox $path | referent node
let result = tg wait $id
snapshot $result '{"exit":0,"output":"recovered"}'

# Plain trees include only the process titles and branches.
snapshot --normalize-ids (tg tree $id) '
	pcs_0000000000000000000000000000
	├╴prepare
	└╴validate
'

# Remove the elapsed times before comparing the trees.
def normalize [] {
	$in | ansi strip | str replace --regex --all '(?m) +(?:\d+m )?<?\d+s$' ''
}

let tree = tg tree --pretty $id | normalize
snapshot --normalize-ids $tree '
	⚙︎ ✓ pcs_0000000000000000000000000000
	├╴⚙︎ ✓ prepare
	└╴⚙︎ ✗ validate
	    missing name
'

let view = tg view --pretty --tree=processes --mode=inline --expand-processes $id | normalize
assert equal $tree $view

let collapsed = tg view --pretty --mode=inline --expand-processes --collapse-process-children $id | normalize
snapshot --normalize-ids $collapsed '
	⚙︎ ✓ pcs_0000000000000000000000000000
	└╴⚙︎ ✗ validate
	    missing name
'
