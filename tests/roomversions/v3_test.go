package tests

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	"github.com/matrix-org/gomatrixserverlib"
	"github.com/tidwall/gjson"

	"github.com/matrix-org/complement/must"
)

func TestRoomVersion3(t *testing.T) {
	testVersion(t, gomatrixserverlib.RoomVersionV3,
		versionTest{"standard_base64_event_ids", testV3StandardBase64EventIDs},
		versionTest{"pdu_format", testV3PDUFormat},
	)
}

// testV3StandardBase64EventIDs checks that an event ID is the event's reference
// hash in standard base64, where version 2 has an ID that names a server.
func testV3StandardBase64EventIDs(t *testing.T, g *group) {
	checkHashVectors(t)

	g.half(t, "3", func(t *testing.T) {
		mustUseReferenceIDs(t, g, "3")
	})
	g.half(t, "2", func(t *testing.T) {
		id := say(t, g.alice, newRoom(t, g.alice, "2", nil), "from hs1")
		mustNameServer(t, id, g.GetFullyQualifiedHomeserverName(t, "hs1"))
	})
}

// mustUseReferenceIDs checks that hs1 gives an event of its own the ID that
// follows from the PDU it sends. A hash in base64 tells the alphabets of room
// versions 3 and 4 apart if it has a character that only one of them has, which
// three in four do, so alice sends messages until one does.
func mustUseReferenceIDs(t *testing.T, g *group, ver gomatrixserverlib.RoomVersion) {
	t.Helper()

	r := newRemote(t, g)
	roomID := newRoom(t, g.alice, ver, nil)
	r.join(t, roomID, r.UserID("charlie"), g.alice)

	for i := 0; i < 20; i++ {
		id, pdu := r.sentPDU(t, g.alice, roomID, fmt.Sprintf("message %d", i))
		want := referenceID(t, ver, json.RawMessage(pdu.Raw))
		must.Equal(t, id, want, "event ID")
		if strings.ContainsAny(want, "+/-_") {
			return
		}
	}

	t.Fatalf("none of twenty event IDs has a character that tells the base64 alphabets apart")
}

// testV3PDUFormat checks that hs1 sends an event without its ID and with bare
// event IDs for references, where version 2 has an ID and pairs.
func testV3PDUFormat(t *testing.T, g *group) {
	sent := func(t *testing.T, ver gomatrixserverlib.RoomVersion) (string, gjson.Result) {
		r := newRemote(t, g)
		roomID := newRoom(t, g.alice, ver, nil)
		r.join(t, roomID, r.UserID("charlie"), g.alice)
		changeLevels(t, g.alice, roomID)
		return r.sentPDU(t, g.alice, roomID, "from hs1")
	}

	g.half(t, "3", func(t *testing.T) {
		_, pdu := sent(t, "3")
		must.Equal(t, pdu.Get("event_id").Exists(), false, "event_id is present")
		mustRefer(t, pdu, func(ref gjson.Result) bool { return ref.Type == gjson.String })
	})
	g.half(t, "2", func(t *testing.T) {
		id, pdu := sent(t, "2")
		mustBeV1PDU(t, pdu, id)
	})
}
