use ../../util/test.nu *

# A caller can mount a readable directory beneath a parent that only the caller can traverse.
if $nu.os-info.name != 'linux' {
	skip_test 'this test requires linux bind mounts'
}

let parent = mktemp --directory
let source = $parent | path join 'target'
mkdir $source
"mounted\n" | save ($source | path join 'file')
^chmod 700 $parent
^chmod 755 $source
^chmod 644 ($source | path join 'file')

for size in [0 1] {
	let local = server spawn --root --config { runner: { sandbox_pool_size: $size } }
	let output = tg run --sandbox --mount $'($source):/target' --executable /bin/sh -- -ec 'read -r line < /target/file; echo "$line"' | complete
	success $output
	assert equal ($output.stdout | str trim) 'mounted'
	server stop $local
}
