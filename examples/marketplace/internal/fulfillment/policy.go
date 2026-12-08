package fulfillment

import "time"

// The marketplace's deadlines, in one place: constants, not settings of a marketplace, until one
// needs its own.

// ShipWithin is how long after the capture of its payment a seller has to ship. Past it the sweep
// cancels the suborder and its money is returned; until the sweep comes the seller may still ship.
const ShipWithin = 7 * 24 * time.Hour

// ReturnWindow is how long after its delivery the units of a suborder may be asked to be returned.
// Past it the money may be released to the seller, and nothing of it is returned any more.
const ReturnWindow = 14 * 24 * time.Hour

// AssumedDelivered is how long after shipment a parcel is taken to have arrived when no delivery is
// reported: the return window then starts, so that a seller is paid whether or not it reports. A
// delivery reported later opens no new window.
const AssumedDelivered = 30 * 24 * time.Hour

// ReceiveWithin is how long after a return is asked for its units have to reach the seller. Past it
// the sweep expires the return; until the sweep comes the seller may still receive them.
const ReceiveWithin = 14 * 24 * time.Hour
