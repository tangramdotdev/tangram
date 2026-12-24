use ../../util/test.nu *

# Switching directly between registered directories applies the second shell to the original environment.

let local = server spawn
$env.XDG_STATE_HOME = $env.TMPDIR
let path = artifact {
	a: {
		tangram.ts: 'export const shell = () => tg.file("#!/bin/sh\nexec env \"$@\" EDITOR=hx BUILD_MODE=release", { executable: true });'
	}
	b: {
		tangram.ts: 'export const shell = () => tg.file("#!/bin/sh\nexec env \"$@\" BUILD_MODE=${BUILD_MODE-debug}", { executable: true });'
	}
}
cd $path
tg env directory add a shell
tg env directory add b shell

let output = ^bash -ec '
	unset TANGRAM_ENVIRONMENT_STATE BUILD_MODE PROMPT_COMMAND
	export EDITOR=original
	cd a
	eval "$(tg shell integration bash)"
	eval "$PROMPT_COMMAND"
	echo "$EDITOR $BUILD_MODE"
	cd ../b
	eval "$PROMPT_COMMAND"
	echo "$EDITOR $BUILD_MODE"
' | complete
success $output
snapshot $output.stdout '
	hx release
	original debug

'
