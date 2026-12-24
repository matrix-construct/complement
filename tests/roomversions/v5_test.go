package tests

import (
	"testing"

	"github.com/matrix-org/gomatrixserverlib"
)

func TestRoomVersion5(t *testing.T) {
	testVersion(t, gomatrixserverlib.RoomVersionV5)
}
