Nexus start handlers and interceptors that return a nil result without an error now produce an internal handler error instead of panicking during response processing.
