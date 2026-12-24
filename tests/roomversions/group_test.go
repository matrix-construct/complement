package tests

import (
	"maps"
	"net/http"
	"testing"

	"github.com/matrix-org/gomatrixserverlib"
	"github.com/matrix-org/gomatrixserverlib/spec"
	"github.com/tidwall/gjson"

	"github.com/matrix-org/complement"
	"github.com/matrix-org/complement/b"
	"github.com/matrix-org/complement/client"
	"github.com/matrix-org/complement/helpers"
	"github.com/matrix-org/complement/match"
	"github.com/matrix-org/complement/must"
)

// group is what the tests of one room version share: two homeservers, two users
// of hs1, and the room versions hs1 advertises. Each test makes its own rooms
// and changes nothing else another test could see.
type group struct {
	complement.Deployment

	alice    *client.CSAPI
	bob      *client.CSAPI
	versions map[string]gjson.Result
}

// versionTest is one test of a group.
type versionTest struct {
	name string
	run  func(t *testing.T, g *group)
}

// testVersion checks that hs1 advertises the room version, then runs the tests
// that belong to it. A version hs1 does not advertise fails that one check and
// skips the tests.
func testVersion(t *testing.T, ver gomatrixserverlib.RoomVersion, tests ...versionTest) {
	t.Helper()

	deployment := complement.Deploy(t, 2)
	defer deployment.Destroy(t)

	g := &group{
		Deployment: deployment,
		alice:      deployment.Register(t, "hs1", helpers.RegistrationOpts{LocalpartSuffix: "alice"}),
		bob:        deployment.Register(t, "hs1", helpers.RegistrationOpts{LocalpartSuffix: "bob"}),
	}
	g.versions = roomVersions(t, g.alice)

	t.Run("advertised", func(t *testing.T) {
		stability := g.versions[string(ver)].Str
		if stability != "stable" && stability != "unstable" {
			t.Errorf("hs1 lists room version %s as %q, want stable or unstable", ver, stability)
		}
	})

	// An empty subtest would pass, and count as a result.
	if len(tests) == 0 {
		return
	}

	t.Run("parallel", func(t *testing.T) {
		for _, test := range tests {
			t.Run(test.name, func(t *testing.T) {
				g.require(t, ver)
				t.Parallel()
				test.run(t, g)
			})
		}

		// Without the version every test above has skipped, and so does this
		// group: a parent of skipped tests would otherwise pass.
		g.require(t, ver)
	})
}

// require skips the test unless hs1 advertises the room version.
func (g *group) require(t *testing.T, ver gomatrixserverlib.RoomVersion) {
	t.Helper()

	if !g.versions[string(ver)].Exists() {
		t.Skipf("hs1 does not advertise room version %s, see TestRoomVersion%s/advertised", ver, ver)
	}
}

// half runs one side of a version boundary as a subtest named for its room
// version, and skips it when hs1 does not advertise that version.
func (g *group) half(t *testing.T, ver gomatrixserverlib.RoomVersion, run func(t *testing.T)) {
	t.Helper()

	t.Run("v"+string(ver), func(t *testing.T) {
		g.require(t, ver)
		run(t)
	})
}

// roomVersions returns the stability of each room version the user's homeserver
// advertises, by version.
func roomVersions(t *testing.T, user *client.CSAPI) map[string]gjson.Result {
	t.Helper()

	return gjson.GetBytes(user.GetCapabilities(t), `capabilities.m\.room_versions.available`).Map()
}

// newRoom has the user create a public room of the version. The options are
// further createRoom parameters, and win over these defaults.
func newRoom(t *testing.T, user *client.CSAPI, ver gomatrixserverlib.RoomVersion, opts map[string]interface{}) string {
	t.Helper()

	params := map[string]interface{}{
		"room_version": string(ver),
		"preset":       "public_chat",
	}
	maps.Copy(params, opts)

	return user.MustCreateRoom(t, params)
}

// say has the user send a message, and returns its event ID once the user's
// homeserver has it in the timeline.
func say(t *testing.T, user *client.CSAPI, roomID, body string) string {
	t.Helper()

	return user.SendEventSynced(t, roomID, b.Event{
		Type:    "m.room.message",
		Content: map[string]interface{}{"msgtype": "m.text", "body": body},
	})
}

// mustNameServer checks that the event ID has the form of room versions 1 and 2,
// and names the server.
func mustNameServer(t *testing.T, eventID string, server spec.ServerName) {
	t.Helper()

	_, domain, err := gomatrixserverlib.SplitID('$', eventID)
	must.NotError(t, "event ID without a server name", err)
	must.Equal(t, domain, server, "server name in event ID "+eventID)
}

// putState has the user set a state event, and returns the answer whatever its
// status. To set one that must succeed, use SendEventSynced.
func putState(t *testing.T, user *client.CSAPI, roomID, eventType, stateKey string, content interface{}) *http.Response {
	t.Helper()

	return user.Do(t, "PUT",
		[]string{"_matrix", "client", "v3", "rooms", roomID, "state", eventType, stateKey},
		client.WithJSONBody(t, content),
	)
}

// mustRefuse checks that the response is an error of this status and errcode.
func mustRefuse(t *testing.T, res *http.Response, status int, errcode string) {
	t.Helper()

	must.MatchResponse(t, res, match.HTTPResponse{
		StatusCode: status,
		JSON:       []match.JSON{match.JSONKeyEqual("errcode", errcode)},
	})
}

// redactEvent has the user redact the event, and returns the event as the
// user's homeserver serves it once the redaction has arrived. Synapse serves no
// m.room.aliases event this way; read the state instead.
func redactEvent(t *testing.T, user *client.CSAPI, roomID, eventID string) gjson.Result {
	t.Helper()

	redactionID := user.MustSendRedaction(t, roomID, map[string]interface{}{}, eventID)
	user.MustSyncUntil(t, client.SyncReq{}, client.SyncTimelineHasEventID(roomID, redactionID))

	return user.MustGetEvent(t, roomID, eventID)
}
