package tests

import (
	"testing"
	"time"

	"github.com/matrix-org/gomatrixserverlib"
)

func TestRoomVersion5(t *testing.T) {
	testVersion(t, gomatrixserverlib.RoomVersionV5,
		versionTest{"key_expiry_enforced", testV5KeyExpiryEnforced},
		versionTest{"key_validity_cap", testV5KeyValidityCap},
	)
}

// testV5KeyExpiryEnforced checks that a signature counts only if its key was
// still valid at the date of the event, from version 5 on.
func testV5KeyExpiryEnforced(t *testing.T, g *group) {
	end := time.Now().Add(2 * time.Hour)

	g.half(t, gomatrixserverlib.RoomVersionV5, func(t *testing.T) {
		checkKeyExpiry(t, g, gomatrixserverlib.RoomVersionV5, end, end, false)
	})
	g.half(t, gomatrixserverlib.RoomVersionV4, func(t *testing.T) {
		checkKeyExpiry(t, g, gomatrixserverlib.RoomVersionV4, end, end, true)
	})
}

// testV5KeyValidityCap checks that a key counts for no more than seven days
// ahead, whatever end it was published with.
func testV5KeyValidityCap(t *testing.T, g *group) {
	now := time.Now()
	checkKeyExpiry(t, g, gomatrixserverlib.RoomVersionV5, now.Add(7*24*time.Hour), now.Add(30*24*time.Hour), false)
}
