package tests

import (
	"testing"

	"github.com/matrix-org/gomatrixserverlib"
)

func TestRoomVersion6(t *testing.T) {
	testVersion(t, gomatrixserverlib.RoomVersionV6)
}
