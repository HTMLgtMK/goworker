package sandbox

// interpreterCmds 解释器命令：带 -c/-e 参数 = 执行任意代码。
var interpreterCmds = map[string]bool{
	"bash": true, "sh": true, "zsh": true, "ksh": true, "dash": true,
	"python": true, "python2": true, "python3": true,
	"perl": true, "ruby": true, "node": true, "php": true, "lua": true,
}

// hasExecFlag 判断参数里是否含 -c/-e 这类执行标志。
func hasExecFlag(args []string, flags ...string) bool {
	for _, a := range args {
		for _, f := range flags {
			if a == f {
				return true
			}
		}
	}
	return false
}
