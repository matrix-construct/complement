package tests

import (
	"testing"

	"github.com/matrix-org/gomatrixserverlib"
	"github.com/tidwall/gjson"

	"github.com/matrix-org/complement/client"
	"github.com/matrix-org/complement/match"
	"github.com/matrix-org/complement/must"
)

func TestRoomVersion9(t *testing.T) {
	testVersion(t, gomatrixserverlib.RoomVersionV9,
		versionTest{"redaction_keeps_authorising_user", testV9RedactionKeepsAuthorisingUser},
	)
}

func testV9RedactionKeepsAuthorisingUser(t *testing.T, g *group) {
	allowed := newRoom(t, g.alice, gomatrixserverlib.RoomVersionV9, nil)
	g.bob.MustJoinRoom(t, allowed, nil)
	g.alice.MustSyncUntil(t, client.SyncReq{}, client.SyncJoinedTo(g.bob.UserID, allowed))

	check := func(ver gomatrixserverlib.RoomVersion, left map[string]interface{}) {
		g.half(t, ver, func(t *testing.T) {
			roomID := newRoom(t, g.alice, ver, map[string]interface{}{
				"initial_state": []map[string]interface{}{{
					"type":      "m.room.join_rules",
					"state_key": "",
					"content": map[string]interface{}{
						"join_rule": "restricted",
						"allow":     []map[string]string{{"type": "m.room_membership", "room_id": allowed}},
					},
				}},
			})
			g.bob.MustJoinRoom(t, roomID, nil)

			var join gjson.Result
			g.alice.MustSyncUntil(t, client.SyncReq{}, client.SyncTimelineHas(roomID, func(ev gjson.Result) bool {
				join = ev
				return ev.Get("type").Str == "m.room.member" && ev.Get("state_key").Str == g.bob.UserID
			}))
			must.MatchGJSON(t, join, match.JSONKeyEqual("content.join_authorised_via_users_server", g.alice.UserID))

			redacted := redactEvent(t, g.alice, roomID, join.Get("event_id").Str)
			must.MatchGJSON(t, redacted, match.JSONKeyEqual("content", left))
		})
	}

	check(gomatrixserverlib.RoomVersionV9, map[string]interface{}{
		"membership":                       "join",
		"join_authorised_via_users_server": g.alice.UserID,
	})
	check(gomatrixserverlib.RoomVersionV8, map[string]interface{}{"membership": "join"})
}
