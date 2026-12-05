package search

// CountingTo is r counting its matches no further than bound, so that a test reaches the bound with
// the products it has.
func CountingTo(r Request, bound int64) Request {
	r.countTo = bound
	return r
}
