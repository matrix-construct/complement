package tests

import (
	"testing"

	"github.com/matrix-org/gomatrixserverlib"
)

func TestRoomVersion8(t *testing.T) {
	testVersion(t, gomatrixserverlib.RoomVersionV8)
}
