function __tg_shell_eval
	set -l output (command tangram $argv)
	set -l status_code $status
	if test $status_code -ne 0
		return $status_code
	end
	if test (count $output) -gt 0
		string join \n $output | source
	end
	return 0
end

if functions -q __tg_shell_update
	functions --erase __tg_shell_update
end

function __tg_shell_update --on-variable PWD
	__tg_shell_eval environment directory update fish
end

function __tg_shell_dispatch
	if test (count $argv) -ge 2; and contains -- "$argv[1]" env environment; and contains -- "$argv[2]" activate deactivate reload
		if contains -- --help $argv; or contains -- -h $argv
			command tangram $argv
			return $status
		end
		__tg_shell_eval environment $argv[2] --shell fish $argv[3..-1]
		return $status
	end
	command tangram $argv
end

function tg
	__tg_shell_dispatch $argv
end

function tangram
	__tg_shell_dispatch $argv
end

function __tg_shell_start --on-event fish_prompt
	functions --erase __tg_shell_start
	__tg_shell_update
end
