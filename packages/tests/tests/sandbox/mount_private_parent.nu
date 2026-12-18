use ../../util/test.nu *

# A server running as root can mount a readable directory beneath a parent that only the caller can traverse.
if $nu.os-info.name != 'linux' {
	skip_test 'this test requires linux bind mounts'
}
if (^id -u | into int) == 0 {
	skip_test 'this test requires a non-root caller'
}

# Keep the parent private to the caller and make the directory and its marker readable to the sandbox.
let parent = mktemp --directory
let source = $parent | path join 'target'
let marker = $source | path join 'marker'
mkdir $source
"mounted\n" | save $marker
^chmod 700 $parent
^chmod 755 $source
^chmod 644 $marker

let reader = artifact {
	tangram.ts: '
		export default async function () {
			const bytes = await tg.host.readFile("/target/marker");
			return tg.encoding.utf8.decode(bytes);
		}
	'
}
for size in [0 1] {
	let local = server spawn --root --config { runner: { sandbox_pool_size: $size } }
	let output = tg run --json --sandbox --mount $'($source):/target,ro' $reader | complete
	success $output 'the root server should mount the directory and run the marker reader'
	assert equal ($output.stdout | from json) "mounted\n" 'the marker should match the file the caller created'
	server stop $local
}
