package tests

import (
	"testing"

	"github.com/matrix-org/gomatrixserverlib"
)

func TestRoomVersion11(t *testing.T) {
	testVersion(t, gomatrixserverlib.RoomVersionV11)
}
