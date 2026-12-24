module github.com/tinguo/goworker/daemon

go 1.26.1

require (
	github.com/charmbracelet/glamour v1.0.0
	github.com/charmbracelet/x/term v0.2.2
	github.com/mattn/go-runewidth v0.0.19
	github.com/muesli/termenv v0.16.0
	github.com/rivo/uniseg v0.4.7
	github.com/robfig/cron/v3 v3.0.1
	github.com/tinguo/goworker/ai-core v0.0.0-00010101000000-000000000000
	github.com/tinguo/goworker/ai-dispatch v0.0.0-00010101000000-000000000000
	github.com/tinguo/goworker/ai-memory v0.0.0-00010101000000-000000000000
	github.com/tinguo/goworker/ai-runtime v0.0.0-00010101000000-000000000000
	github.com/tinguo/goworker/ai-sandbox v0.0.0-00010101000000-000000000000
	gopkg.in/yaml.v3 v3.0.1
)

require (
	github.com/alecthomas/chroma/v2 v2.20.0 // indirect
	github.com/aymanbagabas/go-osc52/v2 v2.0.1 // indirect
	github.com/aymerick/douceur v0.2.0 // indirect
	github.com/charmbracelet/colorprofile v0.2.3-0.20250311203215-f60798e515dc // indirect
	github.com/charmbracelet/lipgloss v1.1.1-0.20250404203927-76690c660834 // indirect
	github.com/charmbracelet/x/ansi v0.10.2 // indirect
	github.com/charmbracelet/x/cellbuf v0.0.13 // indirect
	github.com/charmbracelet/x/exp/slice v0.0.0-20250327172914-2fdc97757edf // indirect
	github.com/clipperhouse/uax29/v2 v2.2.0 // indirect
	github.com/dlclark/regexp2 v1.11.5 // indirect
	github.com/gorilla/css v1.0.1 // indirect
	github.com/lucasb-eyer/go-colorful v1.3.0 // indirect
	github.com/mattn/go-isatty v0.0.20 // indirect
	github.com/microcosm-cc/bluemonday v1.0.27 // indirect
	github.com/muesli/reflow v0.3.0 // indirect
	github.com/xo/terminfo v0.0.0-20220910002029-abceb7e1c41e // indirect
	github.com/yuin/goldmark v1.7.13 // indirect
	github.com/yuin/goldmark-emoji v1.0.6 // indirect
	golang.org/x/mobile v0.0.0-20260908204917-8b95e45f8d3e // indirect
	golang.org/x/mod v0.41.0 // indirect
	golang.org/x/net v0.59.0 // indirect
	golang.org/x/sync v0.23.0 // indirect
	golang.org/x/sys v0.48.0 // indirect
	golang.org/x/term v0.46.0 // indirect
	golang.org/x/text v0.42.0 // indirect
	golang.org/x/tools v0.50.0 // indirect
)

replace (
	github.com/tinguo/goworker/ai-core => ../ai-core
	github.com/tinguo/goworker/ai-dispatch => ../ai-dispatch
	github.com/tinguo/goworker/ai-memory => ../ai-memory
	github.com/tinguo/goworker/ai-runtime => ../ai-runtime
	github.com/tinguo/goworker/ai-sandbox => ../ai-sandbox
)

tool golang.org/x/mobile/cmd/gobind
