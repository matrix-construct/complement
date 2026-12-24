package tests

import (
	"testing"

	"github.com/matrix-org/gomatrixserverlib"
)

func TestRoomVersion7(t *testing.T) {
	testVersion(t, gomatrixserverlib.RoomVersionV7)
}
