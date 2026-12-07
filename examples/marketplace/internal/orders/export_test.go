package orders

// FingerprintOf is what an order placed for r records of it.
func FingerprintOf(r Request) []byte { return r.fingerprint() }
