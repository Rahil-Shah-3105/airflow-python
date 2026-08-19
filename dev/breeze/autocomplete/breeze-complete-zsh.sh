#compdef breeze

_breeze_completion() {
	echo ">>> Entering _breeze_completion()" >&2
    local -a completions
    local -a completions_with_descriptions
    local -a response
    (( ! $+commands[breeze] )) && return 1

    response=("${(@f)$(env COMP_WORDS="${words[*]}" COMP_CWORD=$((CURRENT-1)) _BREEZE_COMPLETE=zsh_complete breeze)}")

	echo "_breeze_completion(): response → $response" >&2
    for type key descr in ${response}; do
        if [[ "$type" == "plain" ]]; then
            if [[ "$descr" == "_" ]]; then
                completions+=("$key")
            else
                completions_with_descriptions+=("$key":"$descr")
            fi
        elif [[ "$type" == "dir" ]]; then
            _path_files -/
        elif [[ "$type" == "file" ]]; then
            _path_files -f
        fi
    done

    if [ -n "$completions_with_descriptions" ]; then
        _describe -V unsorted completions_with_descriptions -U
    fi

    if [ -n "$completions" ]; then
        compadd -U -V unsorted -a completions
    fi
	echo "<<< Exiting _breeze_completion()" >&2
}

compdef _breeze_completion breeze;
