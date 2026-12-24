package tests

import (
	"encoding/json"
	"net/http"
	"slices"
	"testing"

	"github.com/matrix-org/gomatrixserverlib"

	"github.com/matrix-org/complement/must"
)

func TestRoomVersion6(t *testing.T) {
	testVersion(t, gomatrixserverlib.RoomVersionV6,
		versionTest{"aliases_need_power", testV6AliasesNeedPower},
		versionTest{"redaction_strips_aliases", testV6RedactionStripsAliases},
		versionTest{"strict_canonical_json", testV6StrictCanonicalJSON},
		versionTest{"depth_limit", testV6DepthLimit},
		versionTest{"notification_levels_checked", testV6NotificationLevelsChecked},
	)
}

func testV6AliasesNeedPower(t *testing.T, g *group) {
	g.half(t, gomatrixserverlib.RoomVersionV6, func(t *testing.T) {
		roomID := newRoom(t, g.alice, gomatrixserverlib.RoomVersionV6, nil)
		g.bob.MustJoinRoom(t, roomID, nil)

		hs1 := string(g.GetFullyQualifiedHomeserverName(t, "hs1"))
		mustRefuse(t, putAliases(t, g.bob, roomID, hs1), 403, "M_FORBIDDEN")
		must.MatchSuccess(t, putAliases(t, g.alice, roomID, "elsewhere.example"))
	})
	g.half(t, gomatrixserverlib.RoomVersionV5, func(t *testing.T) {
		checkAliasesByServerName(t, g, gomatrixserverlib.RoomVersionV5)
	})
}

func testV6RedactionStripsAliases(t *testing.T, g *group) {
	g.half(t, gomatrixserverlib.RoomVersionV6, func(t *testing.T) {
		checkRedactions(t, g.alice, gomatrixserverlib.RoomVersionV6, aliasesCase(t, g, false))
	})
	g.half(t, gomatrixserverlib.RoomVersionV5, func(t *testing.T) {
		checkRedactions(t, g.alice, gomatrixserverlib.RoomVersionV5, aliasesCase(t, g, true))
	})
}

// testV6StrictCanonicalJSON checks that an event with a number canonical JSON
// has no form for is dropped from version 6 on, and not before.
func testV6StrictCanonicalJSON(t *testing.T, g *group) {
	g.half(t, gomatrixserverlib.RoomVersionV6, func(t *testing.T) {
		checkNumbers(t, g, gomatrixserverlib.RoomVersionV6, false)
	})
	g.half(t, gomatrixserverlib.RoomVersionV5, func(t *testing.T) {
		checkNumbers(t, g, gomatrixserverlib.RoomVersionV5, true)
	})
}

// testV6DepthLimit checks that a PDU can be as deep as the largest integer
// canonical JSON allows, and no deeper.
func testV6DepthLimit(t *testing.T, g *group) {
	r := newRemote(t, g)
	charlie := r.UserID("charlie")
	roomID := newRoom(t, g.alice, gomatrixserverlib.RoomVersionV6, nil)
	room, since := r.join(t, roomID, charlie, g.alice)

	// The event over the limit goes first, its twin within the limit after it.
	at := func(depth string) string {
		id, pdu := r.craft(t, room, textFrom(charlie, "depth "+depth), func(event map[string]json.RawMessage) {
			event["depth"] = json.RawMessage(depth)
		})
		r.push(t, pdu)

		return id
	}
	at("9007199254740992")
	twin := at("9007199254740990")

	if got := taken(r.drain(t, room, charlie, g.alice, since), charlie); !slices.Equal(got, []string{twin}) {
		t.Errorf("hs1 took %v, want only %s, of depth 2^53-2", got, twin)
	}
}

// testV6NotificationLevelsChecked checks that from version 6 on a member may
// not ask for a higher level to notify the room than their own, nor change one
// that is higher.
func testV6NotificationLevelsChecked(t *testing.T, g *group) {
	g.half(t, gomatrixserverlib.RoomVersionV6, func(t *testing.T) {
		roomID, levels := roomWithModerator(t, g, gomatrixserverlib.RoomVersionV6)
		refused := func(level int) {
			levels["notifications"] = map[string]int{"room": level}
			res := putState(t, g.bob, roomID, "m.room.power_levels", "", levels)
			mustRefuse(t, res, http.StatusForbidden, "M_FORBIDDEN")
		}

		// Bob, at 50, may set a level within his own, and may not raise it above.
		setNotificationLevel(t, g.bob, roomID, levels, 40)
		refused(100)

		// Nor may he change one that is above his own.
		setNotificationLevel(t, g.alice, roomID, levels, 100)
		refused(40)
	})
	g.half(t, gomatrixserverlib.RoomVersionV5, func(t *testing.T) {
		roomID, levels := roomWithModerator(t, g, gomatrixserverlib.RoomVersionV5)
		setNotificationLevel(t, g.bob, roomID, levels, 100)
		setNotificationLevel(t, g.bob, roomID, levels, 40)
	})
}
