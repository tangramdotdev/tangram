use ../../util/test.nu *

# Files created through a writable host mount belong to the caller, including with subordinate sandbox identities.
if $nu.os-info.name != 'linux' {
	skip_test 'this test requires linux bind mounts'
}
if (^id -u | into int) == 0 {
	skip_test 'this test requires a non-root caller'
}

let owner = $'(^id -u | str trim):(^id -g | str trim)'
let backends = [
	{ kind: builtin, subordinate_ids: false }
	({ kind: builtin } | merge (container_id_maps --root))
]
for backend in $backends {
	for size in [0 1] {
		let local = server spawn --root --config { runner: { backend: $backend, sandbox_pool_size: $size } }

		# Create a result in a directory that only the caller can write.
		let source = mktemp --directory
		^chmod 755 $source
		let result = $source | path join result
		let script = 'umask 077; printf "mounted\n" > /target/result'
		let output = tg run --sandbox --mount $'($source):/target,rw' --executable /bin/sh -- -ec $script | complete
		success $output 'the sandbox process should write to the directory owned by the caller'
		assert equal (^stat -c '%u:%g' $result | str trim) $owner 'the caller should own the new file'
		assert equal (open --raw $result) "mounted\n" 'the caller should be able to read the private file'
		"edited\n" | save --force $result

		# Require the read-only mount to reject a write that the file permissions allow.
		^chmod 666 $result
		let script = 'read -r line < /target/result; if (echo denied > /target/result) 2>/dev/null; then exit 1; fi; echo "$line"'
		let output = tg run --sandbox --mount $'($source):/target,ro' --executable /bin/sh -- -ec $script | complete
		success $output 'the read-only mount should allow reads and reject writes'
		assert equal $output.stdout "edited\n" 'the sandbox should see the edit made by the caller'
		assert equal (open --raw $result) "edited\n" 'the read-only mount should leave the file unchanged'
		server stop $local
	}
}
