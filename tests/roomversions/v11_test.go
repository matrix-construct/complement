package tests

import (
	"net/url"
	"testing"

	"github.com/matrix-org/gomatrixserverlib"
	"github.com/tidwall/gjson"

	"github.com/matrix-org/complement/b"
	"github.com/matrix-org/complement/client"
	"github.com/matrix-org/complement/federation"
	"github.com/matrix-org/complement/match"
	"github.com/matrix-org/complement/must"
	"github.com/matrix-org/complement/should"
)

func TestRoomVersion11(t *testing.T) {
	testVersion(t, gomatrixserverlib.RoomVersionV11,
		versionTest{"create_omits_creator", testV11CreateOmitsCreator},
		versionTest{"redacts_in_content", testV11RedactsInContent},
		versionTest{"redacts_for_other_clients", testV11RedactsForOtherClients},
		versionTest{"redaction_keeps_more", testV11RedactionKeepsMore},
	)
}

// testV11CreateOmitsCreator checks that createRoom writes no creator into the
// content of the create event from version 11 on, and does before.
func testV11CreateOmitsCreator(t *testing.T, g *group) {
	g.half(t, gomatrixserverlib.RoomVersionV11, func(t *testing.T) {
		if creator := creatorOf(t, g, gomatrixserverlib.RoomVersionV11); creator.Exists() {
			t.Errorf("the create event names a creator: %s", creator.Raw)
		}
	})
	g.half(t, gomatrixserverlib.RoomVersionV10, func(t *testing.T) {
		must.Equal(t, creatorOf(t, g, gomatrixserverlib.RoomVersionV10).Str, g.alice.UserID, "content.creator")
	})
}

func testV11RedactsInContent(t *testing.T, g *group) {
	g.half(t, gomatrixserverlib.RoomVersionV11, func(t *testing.T) {
		target, redaction := sentRedaction(t, g, gomatrixserverlib.RoomVersionV11)
		must.MatchGJSON(t, redaction, match.JSONKeyEqual("content.redacts", target))
	})
	g.half(t, gomatrixserverlib.RoomVersionV10, func(t *testing.T) {
		checkTopLevelRedacts(t, g, gomatrixserverlib.RoomVersionV10)
	})
}

// testV11RedactsForOtherClients checks that a client finds the target of a
// redaction where its room version has it and where other versions do, and that
// it may send a redaction to an older room with the target in the content.
func testV11RedactsForOtherClients(t *testing.T, g *group) {
	// The redaction as hs1 serves it inside the event it redacted, by target.
	embedded := map[string]gjson.Result{}

	for _, ver := range []gomatrixserverlib.RoomVersion{gomatrixserverlib.RoomVersionV11, gomatrixserverlib.RoomVersionV10} {
		g.half(t, ver, func(t *testing.T) {
			roomID, target, redactionID := remoteRedaction(t, g, ver)

			for endpoint, redaction := range asServed(t, g.alice, roomID, redactionID) {
				if err := bothRedacts(redaction, target); err != nil {
					t.Errorf("redaction in %s: %s", endpoint, err)
				}
			}
			embedded[target] = g.alice.MustGetEvent(t, roomID, target).Get("unsigned.redacted_because")
		})
	}

	t.Run("redacted_because", func(t *testing.T) {
		served := 0
		for target, redaction := range embedded {
			if !redaction.Exists() {
				continue
			}
			served++
			if err := bothRedacts(redaction, target); err != nil {
				t.Errorf("redaction in unsigned.redacted_because: %s", err)
			}
		}
		if served == 0 {
			t.Skip("hs1 served no unsigned.redacted_because")
		}
	})

	t.Run("send", func(t *testing.T) {
		g.require(t, gomatrixserverlib.RoomVersionV10)

		roomID := newRoom(t, g.alice, gomatrixserverlib.RoomVersionV10, nil)
		target := say(t, g.alice, roomID, "to be redacted")
		g.alice.SendEventSynced(t, roomID, b.Event{
			Type:    "m.room.redaction",
			Content: map[string]interface{}{"redacts": target},
		})
		must.MatchGJSON(t, g.alice.MustGetEvent(t, roomID, target), match.JSONKeyEqual("content", map[string]interface{}{}))
	})
}

// remoteRedaction has a user of another server redact a message of its own in
// a new room of the version. The redaction names its target only where that
// version has it, so the other place is hs1's to fill. It returns the room and
// the IDs of the message and the redaction, once alice has the redaction.
func remoteRedaction(t *testing.T, g *group, ver gomatrixserverlib.RoomVersion) (roomID, target, redactionID string) {
	t.Helper()

	r := newRemote(t, g)
	charlie := r.UserID("charlie")
	roomID = newRoom(t, g.alice, ver, nil)
	room, since := r.join(t, roomID, charlie, g.alice)

	message := r.MustCreateEvent(t, room, textFrom(charlie, "to be redacted"))
	room.AddEvent(message)
	r.push(t, message.JSON())

	redaction := federation.Event{Type: "m.room.redaction", Sender: charlie, Content: map[string]interface{}{}}
	if ver == gomatrixserverlib.RoomVersionV11 {
		redaction.Content["redacts"] = message.EventID()
	} else {
		redaction.Redacts = message.EventID()
	}
	redacting := r.MustCreateEvent(t, room, redaction)
	room.AddEvent(redacting)
	r.push(t, redacting.JSON())

	g.alice.MustSyncUntil(t, client.SyncReq{Since: since}, client.SyncTimelineHasEventID(roomID, redacting.EventID()))

	return roomID, message.EventID(), redacting.EventID()
}

// bothRedacts checks that a redaction served to a client names its target at
// the top level and in its content.
func bothRedacts(redaction gjson.Result, target string) error {
	return should.MatchGJSON(redaction,
		match.JSONKeyEqual("redacts", target),
		match.JSONKeyEqual("content.redacts", target),
	)
}

// asServed returns the event as each endpoint that serves a timeline shows it to
// the user.
func asServed(t *testing.T, user *client.CSAPI, roomID, eventID string) map[string]gjson.Result {
	t.Helper()

	var synced gjson.Result
	user.MustSyncUntil(t, client.SyncReq{}, client.SyncTimelineHas(roomID, func(ev gjson.Result) bool {
		synced = ev
		return ev.Get("event_id").Str == eventID
	}))

	messages := user.MustDo(t, "GET",
		[]string{"_matrix", "client", "v3", "rooms", roomID, "messages"},
		client.WithQueries(url.Values{"dir": {"b"}, "limit": {"50"}}),
	)

	return map[string]gjson.Result{
		"/sync":     synced,
		"/event":    user.MustGetEvent(t, roomID, eventID),
		"/messages": must.ParseJSON(t, messages.Body).Get(`chunk.#(event_id=="` + eventID + `")`),
	}
}

func testV11RedactionKeepsMore(t *testing.T, g *group) {
	check := func(ver gomatrixserverlib.RoomVersion, since bool) {
		g.half(t, ver, func(t *testing.T) {
			checkRedactions(t, g.alice, ver, version11Cases(g.alice.UserID, since)...)

			// A redaction, itself redacted.
			roomID := newRoom(t, g.alice, ver, nil)
			target := g.alice.SendEventSynced(t, roomID, b.Event{
				Type:    "m.room.message",
				Content: map[string]interface{}{"msgtype": "m.text", "body": "to be redacted"},
			})

			// A server may copy "redacts" from the body into the content of a
			// version 10 redaction. It must not survive there.
			redactionID := g.alice.MustSendRedaction(t, roomID, map[string]interface{}{"reason": "a reason", "redacts": target}, target)
			left := map[string]interface{}{}
			if since {
				left["redacts"] = target
			}
			must.MatchGJSON(t, redactEvent(t, g.alice, roomID, redactionID), match.JSONKeyEqual("content", left))
		})
	}

	check(gomatrixserverlib.RoomVersionV11, true)
	check(gomatrixserverlib.RoomVersionV10, false)
}
