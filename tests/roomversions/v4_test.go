package tests

import (
	"testing"

	"github.com/matrix-org/gomatrixserverlib"
)

func TestRoomVersion4(t *testing.T) {
	testVersion(t, gomatrixserverlib.RoomVersionV4,
		versionTest{"url_safe_base64_event_ids", testV4URLSafeBase64EventIDs},
	)
}

// testV4URLSafeBase64EventIDs checks that an event ID is the event's reference
// hash in URL-safe base64, where version 3 has standard base64.
func testV4URLSafeBase64EventIDs(t *testing.T, g *group) {
	checkHashVectors(t)

	g.half(t, "4", func(t *testing.T) {
		mustUseReferenceIDs(t, g, "4")
	})
	g.half(t, "3", func(t *testing.T) {
		mustUseReferenceIDs(t, g, "3")
	})
}
