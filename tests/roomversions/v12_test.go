package tests

import (
	"testing"

	"github.com/matrix-org/gomatrixserverlib"
)

func TestRoomVersion12(t *testing.T) {
	testVersion(t, gomatrixserverlib.RoomVersionV12)
}
