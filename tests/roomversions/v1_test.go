package tests

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/matrix-org/gomatrixserverlib"
	"github.com/matrix-org/gomatrixserverlib/spec"
	"github.com/matrix-org/util"
	"github.com/tidwall/gjson"
	"github.com/tidwall/sjson"

	"github.com/matrix-org/complement/b"
	"github.com/matrix-org/complement/client"
	"github.com/matrix-org/complement/federation"
	"github.com/matrix-org/complement/helpers"
	"github.com/matrix-org/complement/match"
	"github.com/matrix-org/complement/must"
	"github.com/matrix-org/complement/should"
)

func TestRoomVersion1(t *testing.T) {
	testVersion(t, gomatrixserverlib.RoomVersionV1,
		versionTest{"event_id_domain", testV1EventIDDomain},
		versionTest{"pdu_format", testV1PDUFormat},
		versionTest{"event_id_domain_signature", testV1EventIDDomainSignature},
		versionTest{"aliases_by_server_name", testV1AliasesByServerName},
		versionTest{"redaction_strips_content", testV1RedactionStripsContent},
		versionTest{"lax_canonical_json", testV1LaxCanonicalJSON},
		versionTest{"string_power_levels", testV1StringPowerLevels},
		versionTest{"float_power_levels", testV1FloatPowerLevels},
		versionTest{"notification_levels_unchecked", testV1NotificationLevelsUnchecked},
		versionTest{"create_names_creator", testV1CreateNamesCreator},
		versionTest{"top_level_redacts", testV1TopLevelRedacts},
		versionTest{"make_join_default_ver", testV1MakeJoinDefaultVer},
		versionTest{"make_join_without_room_version", testV1MakeJoinWithoutRoomVersion},
		versionTest{"key_expiry_ignored", testV1KeyExpiryIgnored},
		versionTest{"create_without_room_version", testV1CreateWithoutRoomVersion},
	)
}

// withoutRoomVersion drops room_version from the server's make_join responses.
func withoutRoomVersion(srv *federation.Server) {
	srv.Mux().Use(func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
			if !strings.HasPrefix(req.URL.Path, "/_matrix/federation/v1/make_join/") {
				next.ServeHTTP(w, req)
				return
			}

			res := httptest.NewRecorder()
			next.ServeHTTP(res, req)
			body, err := sjson.DeleteBytes(res.Body.Bytes(), "room_version")
			if err != nil {
				w.WriteHeader(500)
				return
			}

			w.WriteHeader(res.Code)
			w.Write(body)
		})
	})
}

// testV1EventIDDomain checks that an event ID ends in the name of the server that
// made the event, also in a room that another server made.
func testV1EventIDDomain(t *testing.T, g *group) {
	t.Run("remote", func(t *testing.T) {
		r := newRemote(t, g)
		room := r.hostRoom(t, "1", federation.InitialRoomEvents("1", r.UserID("charlie")), g.alice)

		mustNameServer(t, room.CurrentState("m.room.member", g.alice.UserID).EventID(), r.hs1)
		mustNameServer(t, say(t, g.alice, room.RoomID, "from hs1"), r.hs1)
	})

	// Two homeservers check each other's signatures, which the remote does not.
	t.Run("hs2", func(t *testing.T) {
		carol := g.Register(t, "hs2", helpers.RegistrationOpts{LocalpartSuffix: "carol"})
		if !roomVersions(t, carol)["1"].Exists() {
			t.Skip("hs2 does not advertise room version 1")
		}

		hs1 := g.GetFullyQualifiedHomeserverName(t, "hs1")
		hs2 := g.GetFullyQualifiedHomeserverName(t, "hs2")
		meet := func(host spec.ServerName, creator, joiner *client.CSAPI) {
			roomID := newRoom(t, creator, "1", nil)
			joiner.MustJoinRoom(t, roomID, []spec.ServerName{host})

			fromAlice := say(t, g.alice, roomID, "from hs1")
			mustNameServer(t, fromAlice, hs1)
			carol.MustSyncUntil(t, client.SyncReq{}, client.SyncTimelineHasEventID(roomID, fromAlice))

			fromCarol := say(t, carol, roomID, "from hs2")
			mustNameServer(t, fromCarol, hs2)
			g.alice.MustSyncUntil(t, client.SyncReq{}, client.SyncTimelineHasEventID(roomID, fromCarol))
		}

		meet(hs1, g.alice, carol)
		meet(hs2, carol, g.alice)
	})
}

// testV1PDUFormat checks that hs1 sends an event with its ID and with its
// references as pairs, and refuses an event without an ID.
func testV1PDUFormat(t *testing.T, g *group) {
	r := newRemote(t, g)
	charlie := r.UserID("charlie")
	roomID := newRoom(t, g.alice, "1", nil)
	room, since := r.join(t, roomID, charlie, g.alice)
	changeLevels(t, g.alice, roomID)

	id, pdu := r.sentPDU(t, g.alice, roomID, "from hs1")
	mustBeV1PDU(t, pdu, id)

	// The event without an ID goes first, its twin with one after it.
	_, withoutID := r.craft(t, room, textFrom(charlie, "without an ID"), func(event map[string]json.RawMessage) {
		delete(event, "event_id")
	})
	r.push(t, withoutID)
	twin, withID := r.craft(t, room, textFrom(charlie, "with an ID"), func(map[string]json.RawMessage) {})
	r.push(t, withID)

	if got := taken(r.drain(t, room, charlie, g.alice, since), charlie); !slices.Equal(got, []string{twin}) {
		t.Errorf("hs1 took %v from the remote, want only the event with an ID, %s", got, twin)
	}
}

// changeLevels has the user set the power levels of a room it made once more.
// Synapse looks up the hash of the first levels before it has stored them, and
// keeps the empty answer for every later reference to them.
func changeLevels(t *testing.T, user *client.CSAPI, roomID string) {
	t.Helper()

	levels := user.MustGetStateEventContent(t, roomID, "m.room.power_levels", "").Value().(map[string]interface{})
	levels["kick"] = 51 // Synapse drops a state event that changes nothing.
	user.SendEventSynced(t, roomID, b.Event{Type: "m.room.power_levels", StateKey: b.Ptr(""), Content: levels})
}

// mustBeV1PDU checks that the PDU has the form of room versions 1 and 2: it holds
// its event ID, and refers to an event by its ID and an object of hashes.
func mustBeV1PDU(t *testing.T, pdu gjson.Result, eventID string) {
	t.Helper()

	must.Equal(t, pdu.Get("event_id").Str, eventID, "event_id")
	mustRefer(t, pdu, func(ref gjson.Result) bool {
		pair := ref.Array()
		return len(pair) == 2 && pair[0].Type == gjson.String && pair[1].Get("sha256").Type == gjson.String
	})
}

// testV1EventIDDomainSignature checks that hs1 takes an event whose ID names
// another server than the sender's if that server signed it, and only then.
func testV1EventIDDomainSignature(t *testing.T, g *group) {
	r, other := newRemote(t, g), newRemote(t, g)
	charlie := r.UserID("charlie")
	roomID := newRoom(t, g.alice, "1", nil)
	room, since := r.join(t, roomID, charlie, g.alice)

	// Each call makes a new event, whose ID names the other server.
	craft := func(body string) (string, json.RawMessage) {
		return r.craft(t, room, textFrom(charlie, body), func(event map[string]json.RawMessage) {
			event["event_id"] = canonical(t, "$"+util.RandomString(16)+":"+string(other.ServerName()))
		})
	}

	_, bySender := craft("signed by the sender's server")
	r.push(t, bySender)
	twin, byBoth := craft("signed by both servers")
	r.push(t, other.countersign(t, "1", byBoth))

	if got := taken(r.drain(t, room, charlie, g.alice, since), charlie); !slices.Equal(got, []string{twin}) {
		t.Errorf("hs1 took %v, want only %s, which the server in its ID signed", got, twin)
	}
}

// checkAliasesByServerName checks the special auth rule of room versions 1 to 5:
// the server name in the state key of an m.room.aliases event decides alone who
// may send it.
func checkAliasesByServerName(t *testing.T, g *group, ver gomatrixserverlib.RoomVersion) {
	t.Helper()

	roomID := newRoom(t, g.alice, ver, nil)
	g.bob.MustJoinRoom(t, roomID, nil)

	hs1 := string(g.GetFullyQualifiedHomeserverName(t, "hs1"))
	must.MatchSuccess(t, putAliases(t, g.bob, roomID, hs1))
	mustRefuse(t, putAliases(t, g.alice, roomID, "elsewhere.example"), 403, "M_FORBIDDEN")
}

// putAliases has the user set the m.room.aliases event of the server, and
// returns the answer whatever its status.
func putAliases(t *testing.T, user *client.CSAPI, roomID, server string) *http.Response {
	t.Helper()

	return putState(t, user, roomID, "m.room.aliases", server, map[string]interface{}{"aliases": []string{}})
}

func testV1AliasesByServerName(t *testing.T, g *group) {
	checkAliasesByServerName(t, g, gomatrixserverlib.RoomVersionV1)
}

// redactionCase is a state event, and what redaction leaves of its content.
type redactionCase struct {
	eventType string
	stateKey  string
	content   map[string]interface{}
	left      map[string]interface{}
}

// checkRedactions has the user set and redact each event in a new room of the
// version, and checks what is left of its content. It reads the room state,
// where Synapse shows m.room.aliases events too, unlike in /sync and /event.
func checkRedactions(t *testing.T, user *client.CSAPI, ver gomatrixserverlib.RoomVersion, cases ...redactionCase) {
	t.Helper()

	roomID := newRoom(t, user, ver, nil)
	for _, c := range cases {
		eventID := user.Unsafe_SendEventUnsynced(t, roomID, b.Event{
			Type: c.eventType, StateKey: b.Ptr(c.stateKey), Content: c.content,
		})
		redactionID := user.MustSendRedaction(t, roomID, map[string]interface{}{}, eventID)
		user.MustSyncUntil(t, client.SyncReq{}, client.SyncTimelineHasEventID(roomID, redactionID))

		left := user.MustGetStateEventContent(t, roomID, c.eventType, c.stateKey)
		if err := should.MatchGJSON(left, match.JSONKeyEqual("", c.left)); err != nil {
			t.Errorf("content of %s after redaction: %s", c.eventType, err)
		}
	}
}

// version11Cases returns the state events of which redaction leaves more from
// room version 11 on, with what it leaves of them before that or since.
func version11Cases(userID string, since bool) []redactionCase {
	users := map[string]interface{}{userID: 100}
	signed := map[string]interface{}{
		"mxid":  userID,
		"token": "token",
		"signatures": map[string]interface{}{"id.example": map[string]interface{}{
			"ed25519:0": "c2lnbmF0dXJl",
		}},
	}

	levels := redactionCase{
		eventType: "m.room.power_levels",
		content:   map[string]interface{}{"users": users, "invite": 50},
		left:      map[string]interface{}{"users": users},
	}
	member := redactionCase{
		eventType: "m.room.member",
		stateKey:  userID,
		content: map[string]interface{}{
			"membership":         "join",
			"third_party_invite": map[string]interface{}{"display_name": "alice", "signed": signed},
		},
		left: map[string]interface{}{"membership": "join"},
	}
	if since {
		levels.left["invite"] = 50
		member.left["third_party_invite"] = map[string]interface{}{"signed": signed}
	}

	return []redactionCase{levels, member}
}

// aliasesCase returns an m.room.aliases event of hs1, with what redaction leaves
// of it.
func aliasesCase(t *testing.T, g *group, kept bool) redactionCase {
	t.Helper()

	hs1 := string(g.GetFullyQualifiedHomeserverName(t, "hs1"))
	aliases := redactionCase{
		eventType: "m.room.aliases",
		stateKey:  hs1,
		content:   map[string]interface{}{"aliases": []string{"#alias:" + hs1}},
		left:      map[string]interface{}{},
	}
	if kept {
		aliases.left = aliases.content
	}

	return aliases
}

func testV1RedactionStripsContent(t *testing.T, g *group) {
	cases := append(version11Cases(g.alice.UserID, false), aliasesCase(t, g, true))
	checkRedactions(t, g.alice, gomatrixserverlib.RoomVersionV1, cases...)
}

// testV1LaxCanonicalJSON checks that a room before version 6 takes events with
// numbers that canonical JSON has no form for, from a client and from a server.
func testV1LaxCanonicalJSON(t *testing.T, g *group) {
	checkNumbers(t, g, gomatrixserverlib.RoomVersionV1, true)
}

// checkNumbers sends hs1 events whose numbers canonical JSON has no form for,
// and checks that it takes them in a room version that is lax about that, and
// drops them in one that is not.
func checkNumbers(t *testing.T, g *group, ver gomatrixserverlib.RoomVersion, lax bool) {
	t.Helper()

	r := newRemote(t, g)
	charlie := r.UserID("charlie")
	users := map[string]int{g.alice.UserID: 100, charlie: 100}
	roomID := newRoom(t, g.alice, ver, map[string]interface{}{
		"power_level_content_override": map[string]interface{}{"users": users},
	})
	room, since := r.join(t, roomID, charlie, g.alice)

	// The builder refuses such numbers from version 6 on, so they go in after it.
	// Redaction drops the body, so an event that still has one kept its content.
	push := func(ev federation.Event, content map[string]interface{}) string {
		ev.Sender = charlie
		ev.Content = map[string]interface{}{}
		content["body"] = "a number"
		id, pdu := r.craft(t, room, ev, func(event map[string]json.RawMessage) {
			event["content"] = canonical(t, content)
		})
		r.push(t, pdu)

		return id
	}
	message := func(number string) string {
		return push(federation.Event{Type: "m.room.message"}, map[string]interface{}{
			"msgtype": "m.text", "n": json.RawMessage(number),
		})
	}
	levels := func(number string) string {
		return push(federation.Event{Type: "m.room.power_levels", StateKey: b.Ptr("")}, map[string]interface{}{
			"users": users, "users_default": json.RawMessage(number),
		})
	}

	// Each number canonical JSON has no form for goes before its twin.
	larger := message("9007199254740993")
	fraction := message("1.5")
	largest := message("9007199254740991")
	fractionLevel := levels("0.5")
	level := levels("0")

	want := []string{largest, level}
	if lax {
		want = []string{larger, fraction, largest, fractionLevel, level}
	}

	seen := r.drain(t, room, charlie, g.alice, since)
	if got := taken(seen, charlie); !slices.Equal(got, want) {
		t.Errorf("hs1 took %v in room version %s, want %v", got, ver, want)
	}
	for _, ev := range seen {
		if !ev.Get("content.body").Exists() {
			t.Errorf("hs1 kept %s in redacted form only", ev.Get("event_id").Str)
		}
	}

	// That a client's event is refused in a strict room is TestJson's to check.
	if lax {
		g.alice.SendEventSynced(t, roomID, b.Event{
			Type: "m.room.message",
			Content: map[string]interface{}{
				"msgtype": "m.text", "body": "from a client",
				"float": json.RawMessage("1.5"), "integer": json.RawMessage("9007199254740993"),
			},
		})
	}
}

// testV1StringPowerLevels checks that power levels may be strings, with a sign,
// leading zeros and spaces around them.
func testV1StringPowerLevels(t *testing.T, g *group) {
	honoursLevels(t, g, gomatrixserverlib.RoomVersionV1, `" +0050 "`, `"50"`, `"0051"`)
}

// honoursLevels checks that hs1 reads power levels written as given, in JSON. An
// admin on another server gives bob a level, sets what a topic needs, and sets
// what any other state needs. Bob must reach the first and not the second.
func honoursLevels(t *testing.T, g *group, ver gomatrixserverlib.RoomVersion, bob, topic, other string) {
	t.Helper()

	r := newRemote(t, g)
	charlie := r.UserID("charlie")
	roomID := newRoom(t, g.alice, ver, map[string]interface{}{
		"power_level_content_override": map[string]interface{}{
			"users": map[string]int{g.alice.UserID: 100, charlie: 60000},
		},
	})
	g.bob.MustJoinRoom(t, roomID, nil)
	room, since := r.join(t, roomID, charlie, g.alice)

	id, pdu := r.craft(t, room, federation.Event{
		Type: "m.room.power_levels", StateKey: b.Ptr(""), Sender: charlie, Content: map[string]interface{}{},
	}, func(event map[string]json.RawMessage) {
		event["content"] = canonical(t, map[string]interface{}{
			"users": map[string]interface{}{
				g.alice.UserID: 100, charlie: 60000, g.bob.UserID: json.RawMessage(bob),
			},
			"events":        map[string]interface{}{"m.room.topic": json.RawMessage(topic)},
			"state_default": json.RawMessage(other),
		})
	})
	r.push(t, pdu)
	g.alice.MustSyncUntil(t, client.SyncReq{Since: since}, client.SyncTimelineHasEventID(roomID, id))

	g.bob.SendEventSynced(t, roomID, b.Event{
		Type: "m.room.topic", StateKey: b.Ptr(""), Content: map[string]interface{}{"topic": "within reach"},
	})

	res := putState(t, g.bob, roomID, "m.room.name", "", map[string]interface{}{"name": "out of reach"})
	mustRefuse(t, res, http.StatusForbidden, "M_FORBIDDEN")
}

// testV1FloatPowerLevels checks that power levels may be floats, and count as
// what stands before the decimal point.
func testV1FloatPowerLevels(t *testing.T, g *group) {
	honoursLevels(t, g, gomatrixserverlib.RoomVersionV1, "51146.98", "51146.99", "51147.5")
}

// testV1NotificationLevelsUnchecked checks that a member may ask for a higher
// level to notify the room than their own, and change one that is higher.
func testV1NotificationLevelsUnchecked(t *testing.T, g *group) {
	roomID, levels := roomWithModerator(t, g, gomatrixserverlib.RoomVersionV1)
	setNotificationLevel(t, g.bob, roomID, levels, 100)
	setNotificationLevel(t, g.bob, roomID, levels, 40)
}

// roomWithModerator makes a room where bob is at level 50, enough to set the
// power levels, and returns their content.
func roomWithModerator(t *testing.T, g *group, ver gomatrixserverlib.RoomVersion) (string, map[string]interface{}) {
	t.Helper()

	roomID := newRoom(t, g.alice, ver, map[string]interface{}{
		"power_level_content_override": map[string]interface{}{
			"users":  map[string]int{g.alice.UserID: 100, g.bob.UserID: 50},
			"events": map[string]int{"m.room.power_levels": 50},
		},
	})
	g.bob.MustJoinRoom(t, roomID, nil)

	content := g.bob.MustGetStateEventContent(t, roomID, "m.room.power_levels", "")
	levels, ok := content.Value().(map[string]interface{})
	if !ok {
		t.Fatalf("the power levels are no object: %s", content.Raw)
	}

	return roomID, levels
}

// setNotificationLevel has the user set the level that notifying the room needs.
func setNotificationLevel(t *testing.T, user *client.CSAPI, roomID string, levels map[string]interface{}, level int) {
	t.Helper()

	levels["notifications"] = map[string]int{"room": level}
	user.SendEventSynced(t, roomID, b.Event{Type: "m.room.power_levels", StateKey: b.Ptr(""), Content: levels})
}

// testV1CreateNamesCreator checks that createRoom writes the room's creator into
// the content of the create event.
func testV1CreateNamesCreator(t *testing.T, g *group) {
	must.Equal(t, creatorOf(t, g, gomatrixserverlib.RoomVersionV1).Str, g.alice.UserID, "content.creator")
}

// creatorOf has alice make a room of the version, and returns the creator that
// the content of its create event names.
func creatorOf(t *testing.T, g *group, ver gomatrixserverlib.RoomVersion) gjson.Result {
	t.Helper()

	roomID := newRoom(t, g.alice, ver, nil)
	return g.alice.MustGetStateEventContent(t, roomID, "m.room.create", "").Get("creator")
}

// sentRedaction has alice redact a message in a new room of the version, and
// returns the message's ID and the redaction as hs1 sends it to another server.
func sentRedaction(t *testing.T, g *group, ver gomatrixserverlib.RoomVersion) (string, gjson.Result) {
	t.Helper()

	r := newRemote(t, g)
	roomID := newRoom(t, g.alice, ver, nil)
	r.join(t, roomID, r.UserID("charlie"), g.alice)
	target := g.alice.SendEventSynced(t, roomID, b.Event{
		Type:    "m.room.message",
		Content: map[string]interface{}{"msgtype": "m.text", "body": "to be redacted"},
	})
	g.alice.MustSendRedaction(t, roomID, map[string]interface{}{}, target)

	return target, r.awaitPDU(t, roomID, func(pdu gjson.Result) bool { return pdu.Get("type").Str == "m.room.redaction" })
}

// checkTopLevelRedacts checks that a redaction names its target at the top
// level of the event, where room versions 1 to 10 have it.
func checkTopLevelRedacts(t *testing.T, g *group, ver gomatrixserverlib.RoomVersion) {
	t.Helper()

	target, redaction := sentRedaction(t, g, ver)
	must.MatchGJSON(t, redaction, match.JSONKeyEqual("redacts", target))
}

func testV1TopLevelRedacts(t *testing.T, g *group) {
	checkTopLevelRedacts(t, g, gomatrixserverlib.RoomVersionV1)
}

// testV1MakeJoinDefaultVer checks that hs1 answers a make_join request without
// ver as one from a server that supports version 1 only.
func testV1MakeJoinDefaultVer(t *testing.T, g *group) {
	makeJoin := func(t *testing.T, ver gomatrixserverlib.RoomVersion) *http.Response {
		r := newRemote(t, g)
		return r.get(t, makeJoinPath(newRoom(t, g.alice, ver, nil), r.UserID("charlie")))
	}

	g.half(t, "1", func(t *testing.T) {
		must.MatchResponse(t, makeJoin(t, "1"), match.HTTPResponse{StatusCode: 200})
	})
	g.half(t, "2", func(t *testing.T) {
		mustRefuse(t, makeJoin(t, "2"), 400, "M_INCOMPATIBLE_ROOM_VERSION")
	})
}

// makeJoinPath returns the path of a make_join request, without a query.
func makeJoinPath(roomID, userID string) string {
	return "/_matrix/federation/v1/make_join/" + url.PathEscape(roomID) + "/" + url.PathEscape(userID)
}

// testV1MakeJoinWithoutRoomVersion checks that hs1 joins a room whose version the
// make_join response leaves out, with an event of the form of versions 1 and 2.
func testV1MakeJoinWithoutRoomVersion(t *testing.T, g *group) {
	r := newRemote(t, g, withoutRoomVersion)
	room := r.hostRoom(t, "1", federation.InitialRoomEvents("1", r.UserID("charlie")), g.alice)

	mustNameServer(t, room.CurrentState("m.room.member", g.alice.UserID).EventID(), r.hs1)
}

// testV1KeyExpiryIgnored checks that an event dated after its signing key
// expires is as good as any other.
func testV1KeyExpiryIgnored(t *testing.T, g *group) {
	end := time.Now().Add(2 * time.Hour)
	checkKeyExpiry(t, g, gomatrixserverlib.RoomVersionV1, end, end, true)
}

// checkKeyExpiry sends hs1 two events that differ only in their date, an hour
// after the end and an hour before it. The remote publishes its signing key as
// valid until the second date given, which is the end itself unless the test is
// about a key published for longer than it may count. hs1 must take the earlier
// event, and the later one only in a room version that ignores the end of a key.
func checkKeyExpiry(t *testing.T, g *group, ver gomatrixserverlib.RoomVersion, end, published time.Time, ignored bool) {
	t.Helper()

	// The key also signs the requests, so it has to be valid now.
	r := newRemote(t, g, keyValidUntil(published))
	charlie := r.UserID("charlie")
	room, since := r.join(t, newRoom(t, g.alice, ver, nil), charlie, g.alice)

	send := func(date time.Time) string {
		id, pdu := r.craft(t, room, textFrom(charlie, "dated"), func(event map[string]json.RawMessage) {
			event["origin_server_ts"] = canonical(t, spec.AsTimestamp(date))
		})
		r.push(t, pdu)

		return id
	}

	// The event that may be refused goes first.
	after := send(end.Add(time.Hour))
	before := send(end.Add(-time.Hour))

	want := []string{before}
	if ignored {
		want = []string{after, before}
	}

	got := taken(r.drain(t, room, charlie, g.alice, since), charlie)
	slices.Sort(got)
	slices.Sort(want)
	if !slices.Equal(got, want) {
		t.Errorf("hs1 took %v, want %v in room version %s (dated after the end of the key: %s, before: %s)", got, want, ver, after, before)
	}
}

// testV1CreateWithoutRoomVersion checks that hs1 joins a room whose create event
// names no version, and treats it as a room of version 1.
func testV1CreateWithoutRoomVersion(t *testing.T, g *group) {
	r := newRemote(t, g)
	events := federation.InitialRoomEvents("1", r.UserID("charlie"))
	delete(events[0].Content, "room_version")
	room := r.hostRoom(t, "1", events, g.alice)

	// hs1 lets a server that supports only version 1 join only a version 1 room.
	res := r.get(t, makeJoinPath(room.RoomID, r.UserID("dave"))+"?ver=1")
	must.MatchResponse(t, res, match.HTTPResponse{StatusCode: 200})
}
