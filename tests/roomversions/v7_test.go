package tests

import (
	"net/http"
	"testing"

	"github.com/matrix-org/gomatrixserverlib"
	"github.com/tidwall/gjson"

	"github.com/matrix-org/complement/b"
	"github.com/matrix-org/complement/client"
)

func TestRoomVersion7(t *testing.T) {
	testVersion(t, gomatrixserverlib.RoomVersionV7,
		versionTest{"knock_refused", testV7KnockRefused},
	)
}

// testV7KnockRefused checks that nobody can knock on a room before version 7,
// though its join rule says so and nothing else stands in the way.
func testV7KnockRefused(t *testing.T, g *group) {
	g.require(t, gomatrixserverlib.RoomVersionV6)

	roomID := newRoom(t, g.alice, gomatrixserverlib.RoomVersionV6, nil)
	g.alice.SendEventSynced(t, roomID, b.Event{
		Type: "m.room.join_rules", StateKey: b.Ptr(""), Content: map[string]interface{}{"join_rule": "knock"},
	})

	// A refusal is a 403, or another error status with M_FORBIDDEN: the
	// specification lists the first, and ranks an errcode above its status.
	res := knock(t, g.bob, roomID)
	errcode := gjson.GetBytes(client.ParseJSON(t, res), "errcode").Str
	if res.StatusCode != http.StatusForbidden && (res.StatusCode < 400 || errcode != "M_FORBIDDEN") {
		t.Errorf("hs1 answered the knock with %s %s, want 403 or M_FORBIDDEN", res.Status, errcode)
	}

	// Whatever the answer was, the room must not hold the knock.
	mustRefuse(t, g.alice.GetStateEventContent(t, roomID, "m.room.member", g.bob.UserID), http.StatusNotFound, "M_NOT_FOUND")
}

// knock has the user knock on the room, and returns the answer whatever its
// status.
func knock(t *testing.T, user *client.CSAPI, roomID string) *http.Response {
	t.Helper()

	return user.Do(t, "POST", []string{"_matrix", "client", "v3", "knock", roomID},
		client.WithJSONBody(t, map[string]interface{}{}),
	)
}
