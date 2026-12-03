package core

// HostToolCollector collects host-owned tools separately from untrusted declarations.
// The runtime owns the collector for the duration of tool assembly.
type HostToolCollector struct {
	tools []Tool
}

// Add registers a host-owned tool. The returned run tool set captures its executor.
func (c *HostToolCollector) Add(tool Tool) {
	c.tools = append(c.tools, tool)
}

// Tools returns the host-owned definitions collected for tool set construction.
func (c *HostToolCollector) Tools() []Tool {
	return append([]Tool(nil), c.tools...)
}
