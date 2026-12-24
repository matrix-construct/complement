package tests

import (
	"testing"

	"github.com/matrix-org/gomatrixserverlib"
)

func TestRoomVersion10(t *testing.T) {
	testVersion(t, gomatrixserverlib.RoomVersionV10)
}
