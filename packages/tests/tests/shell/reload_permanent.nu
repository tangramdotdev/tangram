use ../../util/test.nu *

# Reloading the startup shell replaces its changes and keeps the project on top.

let local = server spawn
$env.XDG_STATE_HOME = $env.TMPDIR
let path = artifact {
	broken: {
		tangram.ts: 'export function shell() { throw new Error("broken profile"); }'
	}
	home: {
		tangram.ts: 'export const shell = () => tg.file("#!/bin/sh\nexec env \"$@\" PATH=/first:$PATH EDITOR=hx OLD=first EXTRA=yes", { executable: true });'
	}
	project: {
		tangram.ts: 'export const shell = () => tg.file("#!/bin/sh\nexec env \"$@\" PATH=/project:$PATH EDITOR=project", { executable: true });'
	}
	updated: {
		tangram.ts: 'export const shell = () => tg.file("#!/bin/sh\nexec env \"$@\" PATH=/second:$PATH EDITOR=vim", { executable: true });'
	}
}
cd $path
tg shell directory add project shell

let output = ^bash -ec '
	unset TANGRAM_SHELL_STATE TANGRAM_SHELL_BASE EXTRA PROMPT_COMMAND
	export EDITOR=original OLD=original
	original=$PATH
	home="$PWD/home#shell"
	eval "$(tg shell integration bash)"
	tg shell activate --permanent "$home"
	tg shell activate --permanent "$home"
	test "$PATH" = "/first:$original"
	echo "$EDITOR $OLD $EXTRA"

	cd project
	eval "$PROMPT_COMMAND"
	cp ../broken/tangram.ts ../home/tangram.ts
	if tg shell activate --permanent "$home"; then exit 1; fi
	test "$PATH" = "/project:/first:$original"
	echo "$EDITOR $OLD $EXTRA"

	cp ../updated/tangram.ts ../home/tangram.ts
	tg shell activate --permanent "$home"
	test "$PATH" = "/project:/second:$original"
	echo "$EDITOR $OLD ${EXTRA-unset}"
	cd ..
	eval "$PROMPT_COMMAND"
	test "$PATH" = "/second:$original"
	echo "$EDITOR $OLD ${EXTRA-unset}"

	tg shell activate ./project#shell
	tg shell deactivate
	test "$PATH" = "/second:$original"
	echo "$EDITOR"
' | complete
success $output
snapshot $output.stdout '
	hx first yes
	project first yes
	project original unset
	vim original unset
	vim

'
