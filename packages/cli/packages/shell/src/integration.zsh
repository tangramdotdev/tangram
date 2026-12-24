_tg_shell_eval() {
	local output exit_code
	output="$(command tangram "$@")"
	exit_code="$?"
	if [[ "$exit_code" -ne 0 ]]; then
		return "$exit_code"
	fi
	if [[ -n "$output" ]]; then
		eval "$output"
	fi
	return 0
}

_tg_shell_update() {
	_tg_shell_eval environment directory update zsh
}

_tg_shell_update_on_chpwd() {
	local exit_code
	_tg_shell_update
	exit_code="$?"
	if [[ "$exit_code" -eq 0 ]]; then
		_tg_shell_updated_since_prompt=1
	fi
	return "$exit_code"
}

_tg_shell_update_on_precmd() {
	if [[ -n "${_tg_shell_updated_since_prompt:-}" ]]; then
		unset _tg_shell_updated_since_prompt
		return 0
	fi
	_tg_shell_update
}

_tg_shell_dispatch() {
	if [[ "${1-}" == env || "${1-}" == environment ]]; then
		case "${2-}" in
			activate|deactivate|reload)
				local action="$2" argument
				for argument in "$@"; do
					if [[ "$argument" == --help || "$argument" == -h ]]; then
						command tangram "$@"
						return $?
					fi
				done
				shift 2
				_tg_shell_eval environment "$action" --shell zsh "$@"
				return $?
				;;
		esac
	fi
	command tangram "$@"
}

tg() {
	_tg_shell_dispatch "$@"
}

tangram() {
	_tg_shell_dispatch "$@"
}

typeset -ga chpwd_functions
typeset -ga precmd_functions

autoload -Uz add-zsh-hook
add-zsh-hook -D chpwd _tg_shell_update >/dev/null 2>&1
add-zsh-hook -D precmd _tg_shell_update >/dev/null 2>&1
add-zsh-hook -D chpwd _tg_shell_update_on_chpwd >/dev/null 2>&1
add-zsh-hook -D precmd _tg_shell_update_on_precmd >/dev/null 2>&1
add-zsh-hook chpwd _tg_shell_update_on_chpwd
add-zsh-hook precmd _tg_shell_update_on_precmd
