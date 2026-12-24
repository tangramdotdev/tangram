_tg_shell_eval() {
	local output status
	output="$(command tangram "$@")"
	status="$?"
	if [[ "$status" -ne 0 ]]; then
		return "$status"
	fi
	if [[ -n "$output" ]]; then
		eval "$output"
	fi
	return 0
}

_tg_shell_update() {
	_tg_shell_eval environment directory update bash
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
				_tg_shell_eval environment "$action" --shell bash "$@"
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

if [[ -n "${PROMPT_COMMAND:-}" ]]; then
	case ";$PROMPT_COMMAND;" in
		*";_tg_shell_update;"*)
			;;
		*)
			PROMPT_COMMAND="_tg_shell_update;$PROMPT_COMMAND"
			;;
	esac
else
	PROMPT_COMMAND="_tg_shell_update"
fi
