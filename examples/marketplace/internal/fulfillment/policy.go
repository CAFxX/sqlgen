package fulfillment

import "time"

// The marketplace's deadlines, in one place: constants, not settings of a marketplace, until one
// needs its own.

// ShipWithin is how long after the capture of its payment a seller has to ship. Past it the sweep
// cancels the suborder and its money is returned; until the sweep comes the seller may still ship.
const ShipWithin = 7 * 24 * time.Hour
