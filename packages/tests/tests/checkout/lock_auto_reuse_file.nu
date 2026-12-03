use ../../util/test.nu *

# The default lock mode reuses an existing lockfile for a module's dependency lock.

let tmp = mktemp --directory

let local = server spawn

let artifact = artifact {
	tangram.ts: '
		export default async function () {
			let bar = await tg.file("bar");
			return tg.file({
				contents: "foo",
				dependencies: {
					"bar": {
						node: bar,
						options: {
							id: bar.id,
							tag: "bar"
						}
					}
				}
			})
		}
	'
}
let id = tg build $artifact

let path = $tmp | path join "checkout.tg.ts"
tg checkout --lock=file --dependencies=false $id --path $path
tg checkout --force --dependencies=false $id --path $path

# The sibling lockfile should exist.
let lockfile_path = $path | path parse | update extension "lock" | path join
assert ($lockfile_path | path exists)

# The xattr should not exist.
let xattrs = xattr_list $path | where { |name| $name == 'user.tangram.lock' }
assert ($xattrs | is-empty)
