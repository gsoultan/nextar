package ha

// Member is one database node in a cluster.
type Member struct {
	// ID names the node. Unique within the cluster.
	ID string
	// Priority orders candidates that are equally advanced: higher first.
	// Zero is ordinary; a negative priority is never promoted automatically.
	Priority int
	// Preferred marks the node that should be primary when it is healthy:
	// failback moves the primary back to it.
	Preferred bool
}

// Promotable reports whether the member may be promoted without a person.
func (m Member) Promotable() bool { return m.Priority >= 0 }
