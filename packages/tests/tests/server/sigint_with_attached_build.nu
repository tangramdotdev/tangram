use ../../util/test.nu *

# Exercise normal listener shutdown with an attached build and checkpoints disabled.
let local = server spawn --config { advanced: { checkpoints: false } }
let path = artifact {
	tangram.ts: '
		export default async function () {
			console.log("ready");
			await tg.sleep(300);
		}
	',
}

# Wait for the build client to receive the running process's output.
let build = job spawn {
	let id = job id
	tg build --echo $path
	| tee { lines | each { |line| $line | job send --tag $id 0 } | ignore }
	| complete
	| job send --tag $id 0
}
assert equal (job recv --tag $build --timeout 30sec) ready

# Leave the client attached while the server closes its listener and cancels the build.
^kill -INT $local.pid
let output = ^tangram_tests_supervisor wait --directory $local.supervisor --timeout 10 | complete
success $output 'the server must shut down with an attached build'
assert equal ($output.stdout | str trim | into int) 0
failure (job recv --tag $build --timeout 30sec)
