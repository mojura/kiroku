package kiroku

import "errors"

// ErrIsClosed is returned when an action is attempted on a closed instance.
var ErrIsClosed = errors.New("cannot perform action, instance is closed")
