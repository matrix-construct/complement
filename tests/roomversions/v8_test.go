package tests

import (
	"crypto/ed25519"
	"net/http"
	"slices"
	"testing"

	"github.com/matrix-org/gomatrixserverlib"

	"github.com/matrix-org/complement/client"
	"github.com/matrix-org/complement/federation"
	"github.com/matrix-org/complement/match"
	"github.com/matrix-org/complement/must"
)

func TestRoomVersion8(t *testing.T) {
	testVersion(t, gomatrixserverlib.RoomVersionV8,
		versionTest{"restricted_join_refused", testV8RestrictedJoinRefused},
		versionTest{"authorising_server_signs", testV8AuthorisingServerSigns},
		versionTest{"redaction_keeps_allow", testV8RedactionKeepsAllow},
	)
}

// testV8RestrictedJoinRefused checks that membership of another room opens no
// door before version 8, though the join rule says so.
func testV8RestrictedJoinRefused(t *testing.T, g *group) {
	g.require(t, gomatrixserverlib.RoomVersionV7)

	roomID := restrictedRoom(t, g, gomatrixserverlib.RoomVersionV7, "restricted")
	must.MatchResponse(t, g.bob.JoinRoom(t, roomID, nil), match.HTTPResponse{StatusCode: http.StatusForbidden})
}

// restrictedRoom makes a room whose join rule lets in the members of another
// room, and has bob join that other one. In a version that knows the join rule,
// bob could then join both.
func restrictedRoom(t *testing.T, g *group, ver gomatrixserverlib.RoomVersion, joinRule string) string {
	t.Helper()

	allowed := newRoom(t, g.alice, ver, nil)
	g.bob.MustJoinRoom(t, allowed, nil)
	g.bob.MustSyncUntil(t, client.SyncReq{}, client.SyncJoinedTo(g.bob.UserID, allowed))

	return newRoom(t, g.alice, ver, map[string]interface{}{
		"initial_state": []map[string]interface{}{{
			"type":      "m.room.join_rules",
			"state_key": "",
			"content": map[string]interface{}{
				"join_rule": joinRule,
				"allow":     []map[string]string{{"type": "m.room_membership", "room_id": allowed}},
			},
		}},
	})
}

// testV8AuthorisingServerSigns checks that a join that names the user who
// authorised it needs the signature of that user's server from version 8 on, and
// that the name means nothing before.
func testV8AuthorisingServerSigns(t *testing.T, g *group) {
	g.half(t, gomatrixserverlib.RoomVersionV8, func(t *testing.T) {
		checkAuthorisedJoins(t, g, gomatrixserverlib.RoomVersionV8, false)
	})
	g.half(t, gomatrixserverlib.RoomVersionV7, func(t *testing.T) {
		checkAuthorisedJoins(t, g, gomatrixserverlib.RoomVersionV7, true)
	})
}

// checkAuthorisedJoins has three users join a public room, each naming the same
// user of another server as the one who authorised it. That server signed one of
// the joins. The other two hs1 must take only in a room version that ignores the
// name.
func checkAuthorisedJoins(t *testing.T, g *group, ver gomatrixserverlib.RoomVersion, ignored bool) {
	t.Helper()

	r, other := newRemote(t, g), newRemote(t, g)
	charlie := r.UserID("charlie")
	room, since := r.join(t, newRoom(t, g.alice, ver, nil), charlie, g.alice)

	// join pushes the join of a new user of the remote, and returns its event
	// ID. Given a key, it signs the join with it in the other server's name too.
	join := func(localpart string, key ed25519.PrivateKey) string {
		user := r.UserID(localpart)
		event := r.MustCreateEvent(t, room, federation.Event{
			Type: "m.room.member", StateKey: &user, Sender: user,
			Content: map[string]interface{}{
				"membership":                       "join",
				"join_authorised_via_users_server": other.UserID("erin"),
			},
		})
		if key != nil {
			event = event.Sign(string(other.ServerName()), other.KeyID, key)
		}
		r.push(t, event.JSON())

		return event.EventID()
	}

	// The joins that may be refused go first.
	joins := []struct {
		localpart, id string
		want          bool
	}{
		{"unsigned", join("unsigned", nil), ignored},
		{"forged", join("forged", r.Priv), ignored},
		{"signed", join("signed", other.Priv), true},
	}

	seen := r.drain(t, room, charlie, g.alice, since)
	for _, j := range joins {
		if got := slices.Contains(taken(seen, r.UserID(j.localpart)), j.id); got != j.want {
			t.Errorf("hs1 took the %s join: %t, want %t in room version %s", j.localpart, got, j.want, ver)
		}
	}
}

func testV8RedactionKeepsAllow(t *testing.T, g *group) {
	// The rule stays public, as version 7 has no restricted one.
	rules := redactionCase{
		eventType: "m.room.join_rules",
		content: map[string]interface{}{
			"join_rule": "public",
			"allow":     []map[string]string{{"type": "m.room_membership", "room_id": "!other:elsewhere.example"}},
		},
	}
	g.half(t, gomatrixserverlib.RoomVersionV8, func(t *testing.T) {
		rules.left = rules.content
		checkRedactions(t, g.alice, gomatrixserverlib.RoomVersionV8, rules)
	})
	g.half(t, gomatrixserverlib.RoomVersionV7, func(t *testing.T) {
		rules.left = map[string]interface{}{"join_rule": "public"}
		checkRedactions(t, g.alice, gomatrixserverlib.RoomVersionV7, rules)
	})
}
