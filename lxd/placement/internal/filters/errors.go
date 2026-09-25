package filters

// NoCandidatesError is returned by a FilterStage when it legitimately leaves no candidate cluster
// member, as opposed to failing for an unrelated reason such as a database error.
type NoCandidatesError struct {
	// Reason describes why no candidates remain.
	Reason string
}

// Error returns the reason.
func (e *NoCandidatesError) Error() string {
	return e.Reason
}
