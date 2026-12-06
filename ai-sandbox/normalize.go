package sandbox

// interpreterCmds identifies commands that may interpret external or dynamic code.
var interpreterCmds = map[string]bool{
	"bash": true, "sh": true, "zsh": true, "ksh": true, "dash": true,
	"python": true, "python2": true, "python3": true,
	"perl": true, "ruby": true, "node": true, "php": true, "lua": true,
}
