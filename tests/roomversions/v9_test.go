package tests

import (
	"testing"

	"github.com/matrix-org/gomatrixserverlib"
)

func TestRoomVersion9(t *testing.T) {
	testVersion(t, gomatrixserverlib.RoomVersionV9)
}
