package tests

import (
	"testing"

	"github.com/matrix-org/gomatrixserverlib"
)

func TestRoomVersion1(t *testing.T) {
	testVersion(t, gomatrixserverlib.RoomVersionV1)
}
