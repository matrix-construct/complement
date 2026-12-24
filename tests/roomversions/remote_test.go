package tests

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/matrix-org/gomatrixserverlib"
	"github.com/matrix-org/gomatrixserverlib/fclient"
	"github.com/matrix-org/gomatrixserverlib/spec"
	"github.com/tidwall/gjson"

	"github.com/matrix-org/complement"
	"github.com/matrix-org/complement/client"
	"github.com/matrix-org/complement/federation"
	"github.com/matrix-org/complement/helpers"
	"github.com/matrix-org/complement/must"
)

// remote is a Complement federation server in the hands of one test. It is not
// shared between tests: the server keeps its rooms in a map without a lock, and
// hs1 remembers the signing keys of a server by its name.
type remote struct {
	*federation.Server

	deployment complement.Deployment
	hs1        spec.ServerName

	mu      sync.Mutex
	pdus    []gjson.Result
	arrived chan struct{}
}

// newRemote starts a federation server for the length of the test. It serves its
// key, joins and transactions, and an option adds what else the test needs. The
// options go first, and the first route that matches a request serves it, so an
// option can also replace a stock route.
func newRemote(t *testing.T, g *group, opts ...func(*federation.Server)) *remote {
	t.Helper()

	r := &remote{
		deployment: g.Deployment,
		hs1:        g.GetFullyQualifiedHomeserverName(t, "hs1"),
		arrived:    make(chan struct{}),
	}

	r.Server = federation.NewServer(t, g.Deployment, append(opts,
		sendJoinWithSlash,
		federation.HandleKeyRequests(),
		federation.HandleMakeSendJoinRequests(),
		federation.HandleTransactionRequests(nil, nil),
	)...)

	// hs1 may ask a new peer for profiles and devices, which no test answers.
	r.UnexpectedRequestsAreErrors = false
	r.Mux().Use(r.capture)
	t.Cleanup(r.Listen())

	return r
}

// sendJoinWithSlash serves send_join for any event ID. One in standard base64 can
// hold a slash, which the stock route does not match, or two in a row, which the
// router would answer with a redirect.
func sendJoinWithSlash(srv *federation.Server) {
	srv.Mux().SkipClean(true)
	srv.Mux().HandleFunc("/_matrix/federation/v2/send_join/{roomID}/{eventID:.+}", func(w http.ResponseWriter, req *http.Request) {
		federation.SendJoinRequestsHandler(srv, w, req, false, false)
	}).Methods("PUT")
}

// join joins the remote's user to a room hs1 is in. It returns the remote's view
// of the room, and a sync token of the watcher from after the join.
func (r *remote) join(t *testing.T, roomID, userID string, watcher *client.CSAPI) (*federation.ServerRoom, string) {
	t.Helper()

	room := r.MustJoinRoom(t, r.deployment, r.hs1, roomID, userID)
	since := watcher.MustSyncUntil(t, client.SyncReq{}, client.SyncJoinedTo(userID, roomID))

	return room, since
}

// hostRoom makes a room on the remote out of the events, and joins the user of
// hs1 to it.
func (r *remote) hostRoom(
	t *testing.T,
	ver gomatrixserverlib.RoomVersion,
	events []federation.Event,
	user *client.CSAPI,
) *federation.ServerRoom {
	t.Helper()

	var opts []federation.ServerRoomOpt
	if gomatrixserverlib.MustGetRoomVersion(ver).EventFormat() == gomatrixserverlib.EventFormatV1 {
		opts = append(opts, federation.WithImpl(&federation.ServerRoomImplCustom{ProtoEventCreatorFn: pairReferences}))
	}

	room := r.MustMakeRoom(t, ver, events, opts...)
	user.MustJoinRoom(t, room.RoomID, []spec.ServerName{r.ServerName()})

	// The stock handler takes a join whose content hash is wrong, and redacts it.
	if room.CurrentState("m.room.member", user.UserID).Redacted() {
		t.Errorf("the content hash of hs1's join to %s is wrong", room.RoomID)
	}

	return room
}

// pairReferences gives a proto event its references in the form room versions 1
// and 2 have on the wire, as pairs of an event ID and its hashes. By default a
// make_join response would list bare IDs. The hashes are left out, as no
// homeserver reads them. A test that sets PrevEvents or AuthEvents itself must
// give []string; anything else is dropped.
func pairReferences(
	def federation.ServerRoomImpl,
	room *federation.ServerRoom,
	ev federation.Event,
) (*gomatrixserverlib.ProtoEvent, error) {
	proto, err := def.ProtoEventCreator(room, ev)
	if err != nil {
		return nil, err
	}

	pair := func(refs interface{}) []interface{} {
		ids, _ := refs.([]string)
		pairs := make([]interface{}, len(ids))
		for i, id := range ids {
			pairs[i] = []interface{}{id, map[string]string{"sha256": ""}}
		}

		return pairs
	}

	proto.PrevEvents = pair(proto.PrevEvents)
	proto.AuthEvents = pair(proto.AuthEvents)
	return proto, nil
}

// push sends the PDUs to hs1 in one transaction, and returns its result for each
// by event ID. A PDU that hs1 could not parse has no result, and one refused by
// the auth rules may have a result without an error: use drain to tell whether
// an event was accepted.
func (r *remote) push(t *testing.T, pdus ...json.RawMessage) map[string]fclient.PDUResult {
	t.Helper()

	res, err := r.FederationClient(r.deployment).SendTransaction(context.Background(), gomatrixserverlib.Transaction{
		TransactionID: gomatrixserverlib.TransactionID(helpers.GetTxnID("roomversions")),
		Origin:        r.ServerName(),
		Destination:   r.hs1,
		PDUs:          pdus,
	})
	must.NotError(t, "failed to send a transaction", err)

	return res.PDUs
}

// drain sends a last message to the room, waits until the watcher sees it, and
// returns the timeline events the watcher saw from the sync token up to it. An
// event pushed before and missing from them was refused, since hs1 takes the
// events of a room in the order they come. Such an event must not be added to
// the remote's room, or the last message would build on it.
func (r *remote) drain(
	t *testing.T,
	room *federation.ServerRoom,
	sender string,
	watcher *client.CSAPI,
	since string,
) []gjson.Result {
	t.Helper()

	last := r.MustCreateEvent(t, room, federation.Event{
		Type:    "m.room.message",
		Sender:  sender,
		Content: map[string]interface{}{"msgtype": "m.text", "body": "last"},
	})
	room.AddEvent(last)

	if refused := r.push(t, last.JSON())[last.EventID()].Error; refused != "" {
		t.Fatalf("hs1 refused the last message: %s", refused)
	}

	// A timeline cut short would hide an event that hs1 took.
	var seen []gjson.Result
	timeline := "rooms.join." + client.GjsonEscape(room.RoomID) + ".timeline"
	filter := `{"room":{"timeline":{"limit":50}}}`
	watcher.MustSyncUntil(t, client.SyncReq{Since: since, Filter: filter}, func(_ string, res gjson.Result) error {
		if res.Get(timeline + ".limited").Bool() {
			t.Fatalf("hs1 cut the timeline of %s short", room.RoomID)
		}
		for _, ev := range res.Get(timeline + ".events").Array() {
			seen = append(seen, ev)
			if ev.Get("event_id").Str == last.EventID() {
				return nil
			}
		}

		return fmt.Errorf("the last message has not reached %s", room.RoomID)
	})

	return seen
}

// taken returns the IDs of the sender's events among those drain saw, less the
// last message: what hs1 accepted from the sender since the sync token, in the
// order it took them. An event the sender pushed that is not among them was
// refused.
func taken(seen []gjson.Result, sender string) []string {
	ids := []string{}
	for _, ev := range seen[:len(seen)-1] {
		if ev.Get("sender").Str == sender {
			ids = append(ids, ev.Get("event_id").Str)
		}
	}

	return ids
}

// textFrom returns a message of a user of the remote.
func textFrom(sender, body string) federation.Event {
	return federation.Event{
		Type:    "m.room.message",
		Sender:  sender,
		Content: map[string]interface{}{"msgtype": "m.text", "body": body},
	}
}

// get sends hs1 a signed GET request for the path, which must be escaped, and
// returns the answer whatever its status.
func (r *remote) get(t *testing.T, path string) *http.Response {
	t.Helper()

	req := fclient.NewFederationRequest("GET", r.ServerName(), r.hs1, path)
	res, err := r.DoFederationRequest(context.Background(), t, r.deployment, req)
	must.NotError(t, "failed to send a federation request", err)

	return res
}

// capture keeps the PDUs of every transaction hs1 sends, as they were on the
// wire. The events the stock handler parses and adds to the room no longer show
// that form.
func (r *remote) capture(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if !strings.HasPrefix(req.URL.Path, "/_matrix/federation/v1/send/") {
			next.ServeHTTP(w, req)
			return
		}

		body, err := io.ReadAll(req.Body)
		if err != nil {
			w.WriteHeader(400)
			return
		}
		req.Body = io.NopCloser(bytes.NewReader(body))

		// Deferred, since the stock handler panics on a PDU it cannot parse.
		defer func() {
			r.mu.Lock()
			defer r.mu.Unlock()

			r.pdus = append(r.pdus, gjson.GetBytes(body, "pdus").Array()...)
			close(r.arrived)
			r.arrived = make(chan struct{})
		}()

		next.ServeHTTP(w, req)
	})
}

// awaitPDU waits until hs1 has sent a PDU of the room that is wanted, and returns
// the PDU as it was on the wire. It checks that the PDU's content hash covers
// that form: the stock handler would only redact its copy of an event whose hash
// is wrong, where a homeserver would lose the event's content.
func (r *remote) awaitPDU(t *testing.T, roomID string, wanted func(pdu gjson.Result) bool) gjson.Result {
	t.Helper()

	matches := func(pdu gjson.Result) bool { return pdu.Get("room_id").Str == roomID && wanted(pdu) }
	timeout := time.After(10 * time.Second)
	for {
		r.mu.Lock()
		pdus, arrived := r.pdus, r.arrived
		r.mu.Unlock()

		if i := slices.IndexFunc(pdus, matches); i >= 0 {
			hash := contentHash(t, json.RawMessage(pdus[i].Raw))
			must.Equal(t, pdus[i].Get("hashes.sha256").Str, hash, "content hash of the PDU hs1 sent")
			return pdus[i]
		}

		select {
		case <-arrived:
		case <-timeout:
			t.Fatalf("hs1 did not send the wanted PDU, only %v", pdus)
		}
	}
}

// sentPDU has the user send a message to a room the remote is in, and returns
// its event ID and the PDU the remote got.
func (r *remote) sentPDU(t *testing.T, user *client.CSAPI, roomID, body string) (string, gjson.Result) {
	t.Helper()

	id := say(t, user, roomID, body)
	return id, r.awaitPDU(t, roomID, func(pdu gjson.Result) bool {
		return pdu.Get("content.body").Str == body
	})
}

// keyValidUntil serves the server's signing key with this valid_until_ts, in
// place of the stock handler's day from now.
func keyValidUntil(validUntil time.Time) func(*federation.Server) {
	return func(srv *federation.Server) {
		srv.Mux().PathPrefix("/_matrix/key/v2/server").Methods("GET").HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
			name := srv.ServerName()
			fields, err := json.Marshal(gomatrixserverlib.ServerKeyFields{
				ServerName: name,
				VerifyKeys: map[gomatrixserverlib.KeyID]gomatrixserverlib.VerifyKey{
					srv.KeyID: {Key: spec.Base64Bytes(srv.Priv.Public().(ed25519.PublicKey))},
				},
				ValidUntilTS:  spec.AsTimestamp(validUntil),
				OldVerifyKeys: map[gomatrixserverlib.KeyID]gomatrixserverlib.OldVerifyKey{},
			})
			if err != nil {
				w.WriteHeader(500)
				return
			}

			signed, err := gomatrixserverlib.SignJSON(string(name), srv.KeyID, srv.Priv, fields)
			if err != nil {
				w.WriteHeader(500)
				return
			}
			w.Write(signed)
		})
	}
}
