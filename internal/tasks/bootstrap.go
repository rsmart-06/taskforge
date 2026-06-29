package tasks

// DefaultRegistry returns a registry with all built-in task handlers.
// Additional handlers can be registered by callers without modifying engine code.
func DefaultRegistry() *Registry {
	reg := NewRegistry()
	reg.Register(NewHTTPTask())
	reg.Register(NewScriptTask())
	reg.Register(NewTransformTask())
	reg.Register(NewNotifyTask())
	return reg
}
