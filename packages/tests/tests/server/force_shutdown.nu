use ../../util/test.nu *

# A stop signal forces exit during either a graceful stop or a restart.
for signals in [[INT TERM] [TERM INT] [USR1 TERM] [USR1 INT]] {
	let local = server spawn --config { advanced: { checkpoints: true } }
	let watch = checkpoint watch server.shutdown
	^kill $'-($signals.0)' $local.pid
	checkpoint wait $watch | ignore
	^kill $'-($signals.1)' $local.pid
	let exit = ^tangram_tests_supervisor wait --directory $local.supervisor --timeout 10 | str trim | into int
	assert equal $exit 130
}
