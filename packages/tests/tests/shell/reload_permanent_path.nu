use ../../util/test.nu *

# Reloading the startup shell removes the entries that it added to an edited path and keeps the user's entries.

let local = server spawn
$env.XDG_STATE_HOME = $env.TMPDIR
let path = artifact {
	home: {
		tangram.ts: 'export const shell = () => tg.file("#!/bin/sh\nexec env \"$@\" PATH=/first:$PATH", { executable: true });'
	}
	replaced: {
		tangram.ts: 'export const shell = () => tg.file("#!/bin/sh\nexec /usr/bin/env \"$@\" PATH=/only:/usr/bin:/bin", { executable: true });'
	}
	updated: {
		tangram.ts: 'export const shell = () => tg.file("#!/bin/sh\nexec env \"$@\" PATH=/second:$PATH", { executable: true });'
	}
}
cd $path

let output = ^bash -ec '
	unset TANGRAM_SHELL_STATE TANGRAM_SHELL_BASE PROMPT_COMMAND
	original=$PATH
	tangram=$(command -v tangram)
	show() {
		echo "${PATH/"$original"/<original>}"
	}
	activate() {
		local output
		output=$("$tangram" shell activate --permanent bash "$PWD/$1#shell")
		eval "$output"
	}

	# Reload after adding entries to both ends of the path.
	activate home
	export PATH="/before:$PATH:/after"
	show
	activate updated
	show
	activate updated
	show

	# Reload in a nested shell whose startup file edits the path first.
	export original tangram
	export -f activate show
	bash -ec "export PATH=/nested:\$PATH; activate home; show"

	# Restore the entries that a shell dropped from the path.
	activate replaced
	export PATH="/user:$PATH"
	activate home
	case ":$PATH:" in
		*:/only:*) echo "kept the old entry" ;;
	esac
	for entry in /first /user /before /after "$(dirname "$tangram")"; do
		case ":$PATH:" in
			*":$entry:"*) ;;
			*) echo "lost $entry" ;;
		esac
	done
' | complete
success $output
snapshot $output.stdout '
	/before:/first:<original>:/after
	/second:/before:<original>:/after
	/second:/before:<original>:/after
	/first:/nested:/before:<original>:/after

'
