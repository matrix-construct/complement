package tests

import (
	"net/http"
	"slices"
	"testing"

	"github.com/matrix-org/gomatrixserverlib"

	"github.com/matrix-org/complement/b"
	"github.com/matrix-org/complement/federation"
)

func TestRoomVersion10(t *testing.T) {
	testVersion(t, gomatrixserverlib.RoomVersionV10,
		versionTest{"knock_restricted_refused", testV10KnockRestrictedRefused},
		versionTest{"integer_power_levels", testV10IntegerPowerLevels},
	)
}

// testV10KnockRestrictedRefused checks that the join rule "knock_restricted" lets
// nobody knock or join before version 10.
func testV10KnockRestrictedRefused(t *testing.T, g *group) {
	g.require(t, gomatrixserverlib.RoomVersionV9)

	roomID := restrictedRoom(t, g, gomatrixserverlib.RoomVersionV9, "knock_restricted")
	if res := knock(t, g.bob, roomID); res.StatusCode != http.StatusForbidden {
		t.Errorf("hs1 answered the knock with %s, want 403", res.Status)
	}
	if res := g.bob.JoinRoom(t, roomID, nil); res.StatusCode != http.StatusForbidden {
		t.Errorf("hs1 answered the join with %s, want 403", res.Status)
	}
}

// testV10IntegerPowerLevels checks that a string is no power level from version
// 10 on, wherever in the event it stands, and is one before.
func testV10IntegerPowerLevels(t *testing.T, g *group) {
	g.half(t, gomatrixserverlib.RoomVersionV10, func(t *testing.T) {
		r := newRemote(t, g)
		charlie := r.UserID("charlie")
		users := map[string]interface{}{g.alice.UserID: 100, charlie: 100}
		roomID := newRoom(t, g.alice, gomatrixserverlib.RoomVersionV10, map[string]interface{}{
			"power_level_content_override": map[string]interface{}{"users": users},
		})
		room, since := r.join(t, roomID, charlie, g.alice)

		push := func(levels map[string]interface{}) string {
			event := r.MustCreateEvent(t, room, federation.Event{
				Type: "m.room.power_levels", StateKey: b.Ptr(""), Sender: charlie, Content: levels,
			})
			r.push(t, event.JSON())
			return event.EventID()
		}

		// The places a level can stand in.
		places := []func(level interface{}) map[string]interface{}{
			func(level interface{}) map[string]interface{} {
				return map[string]interface{}{"users": map[string]interface{}{g.alice.UserID: 100, charlie: 100, g.bob.UserID: level}}
			},
			func(level interface{}) map[string]interface{} {
				return map[string]interface{}{"users": users, "events": map[string]interface{}{"m.room.topic": level}}
			},
			func(level interface{}) map[string]interface{} {
				return map[string]interface{}{"users": users, "notifications": map[string]interface{}{"room": level}}
			},
			func(level interface{}) map[string]interface{} {
				return map[string]interface{}{"users": users, "ban": level}
			},
		}

		// The four with a string go first, their twins with an integer after them.
		for _, place := range places {
			push(place("50"))
		}
		var twins []string
		for _, place := range places {
			twins = append(twins, push(place(50)))
		}

		if got := taken(r.drain(t, room, charlie, g.alice, since), charlie); !slices.Equal(got, twins) {
			t.Errorf("hs1 took the power levels %v, want only those without a string, %v", got, twins)
		}
	})
	g.half(t, gomatrixserverlib.RoomVersionV9, func(t *testing.T) {
		honoursLevels(t, g, gomatrixserverlib.RoomVersionV9, `" +0050 "`, `"50"`, `"0051"`)
	})
}
