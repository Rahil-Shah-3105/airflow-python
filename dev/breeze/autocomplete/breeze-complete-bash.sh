_breeze_completion() {
	echo ">>> Entering _breeze_completion()" >&2
    local IFS=$'\n'
    local response

    response=$(env COMP_WORDS="${COMP_WORDS[*]}" COMP_CWORD=$COMP_CWORD _BREEZE_COMPLETE=bash_complete $1)

	echo "_breeze_completion(): response → $response" >&2
    for completion in $response; do
        IFS=',' read type value <<< "$completion"

        if [[ $type == 'dir' ]]; then
            COMPREPLY=()
            compopt -o dirnames
			echo "_breeze_completion(): COMPREPLY → $COMPREPLY" >&2
        elif [[ $type == 'file' ]]; then
            COMPREPLY=()
            compopt -o default
        elif [[ $type == 'plain' ]]; then
            COMPREPLY+=($value)
        fi
    done

	echo "<<< Exiting _breeze_completion()" >&2
    return 0
}

_breeze_completion_setup() {
	echo ">>> Entering _breeze_completion_setup()" >&2
    complete -o nosort -F _breeze_completion breeze
	echo "<<< Exiting _breeze_completion_setup()" >&2
}

_breeze_completion_setup;
