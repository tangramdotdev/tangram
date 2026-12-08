use ../../util/test.nu *

# Swapping a mount source path to a symlink after validation cannot redirect the sandbox mount.

if $nu.os-info.name != 'linux' {
	skip_test 'this test requires linux bind mounts'
}

let server = server spawn --config {
	advanced: { checkpoints: true },
}

let directory = mktemp --directory
let allowed = $directory | path join 'allowed'
let moved = $directory | path join 'moved'
let secret = $directory | path join 'secret'
mkdir $allowed $secret
"allowed\n" | save ($allowed | path join 'file')
"secret\n" | save ($secret | path join 'file')

# Hold a warm pooled sandbox before mounting, move the allowed directory away, and replace its path with a symlink to secret.
let configure = checkpoint watch runner.sandbox.pool.configure
let sandbox = tg sandbox create --no-tokens --mount $'($allowed):/mnt,ro' | referent node
checkpoint wait $configure | ignore
^mv $allowed $moved
^ln -s $secret $allowed
checkpoint pass $configure | ignore
checkpoint unwatch $configure

# The sandbox must mount the original pinned directory, not the symlink target.
tg sandbox status --until started $sandbox
let output = tg run $'--sandbox=($sandbox)' --executable /bin/sh -- -ec 'read -r line < /mnt/file; printf "%s\n" "$line"' | str trim
assert equal $output 'allowed'

# Stop the sandbox, restore the allowed directory, then delete it and replace it with a symlink to secret after restart validation.
tg sandbox stop $sandbox
tg sandbox status --until stopped $sandbox
^rm $allowed
^mv $moved $allowed
let enqueue = checkpoint watch sandbox.start.enqueue --params { sandbox: $sandbox }
let job = job spawn {
	let id = job id
	tg sandbox start --wait $sandbox | complete | job send --tag $id 0
}
checkpoint wait $enqueue | ignore
^rm -rf $allowed
^ln -s $secret $allowed
checkpoint pass $enqueue | ignore
checkpoint unwatch $enqueue

# The restarted boot must fail instead of mounting the symlink target.
job recv --tag $job | ignore
let outcome = tg sandbox wait $sandbox | from json
assert equal $outcome.error.message 'the sandbox process exited'
assert ($outcome.error.values.stderr | str contains 'failed to securely open the bind source')
let data = tg sandbox get $sandbox | from json | get data
assert equal $data.status destroyed
