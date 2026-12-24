package tests

import (
	"encoding/json"
	"net/http"
	"testing"

	"github.com/gorilla/mux"
	"github.com/matrix-org/gomatrixserverlib"
	"github.com/matrix-org/gomatrixserverlib/fclient"
	"github.com/matrix-org/gomatrixserverlib/spec"

	"github.com/matrix-org/complement/federation"
	"github.com/matrix-org/complement/must"
)

func TestRoomVersion12(t *testing.T) {
	testVersion(t, gomatrixserverlib.RoomVersionV12,
		versionTest{"room_id_names_create", testV12RoomIDNamesCreate},
	)
}

// testV12RoomIDNamesCreate checks that hs1 does not join a room whose ID is not
// that of its create event. It joins a room made and served the same way whose
// ID is.
func testV12RoomIDNamesCreate(t *testing.T, g *group) {
	rooms := map[string]*federation.ServerRoom{}
	r := newRemote(t, g, serveJoins(rooms))
	charlie := r.UserID("charlie")

	// Both rooms are made before hs1 is let in, as the map has no lock.
	good, bad := r.v12Room(t, charlie, false), r.v12Room(t, charlie, true)
	rooms[good.RoomID], rooms[bad.RoomID] = good, bad

	g.alice.MustJoinRoom(t, good.RoomID, []spec.ServerName{r.ServerName()})
	must.MatchFailure(t, g.alice.JoinRoom(t, bad.RoomID, []spec.ServerName{r.ServerName()}))
}

// v12Room builds a version 12 room of the creator's on the remote, as
// MustMakeRoom does. A misnamed room carries the ID of a create event that is
// in no room, and differs from a sound one in nothing else.
func (r *remote) v12Room(t *testing.T, creator string, misnamed bool) *federation.ServerRoom {
	t.Helper()

	events := federation.InitialRoomEvents("12", creator)
	room := federation.NewServerRoom("12", "")
	named := r.MustCreateEvent(t, room, events[0])
	room.AddEvent(named)

	if misnamed {
		named = r.MustCreateEvent(t, federation.NewServerRoom("12", ""), federation.InitialRoomEvents("12", creator)[0])
	}
	room.RoomID = "!" + named.EventID()[1:]

	for _, ev := range events[1:] {
		room.AddEvent(r.MustCreateEvent(t, room, ev))
	}

	return room
}

// serveJoins answers make_join and send_join for the rooms, by the room ID
// their events carry. The stock handlers know a version 12 room only by the ID
// of its create event.
func serveJoins(rooms map[string]*federation.ServerRoom) func(*federation.Server) {
	return func(srv *federation.Server) {
		answer := func(body func(room *federation.ServerRoom, userID string) interface{}) http.HandlerFunc {
			return func(w http.ResponseWriter, req *http.Request) {
				vars := mux.Vars(req)
				room, known := rooms[vars["roomID"]]
				if !known {
					w.WriteHeader(http.StatusNotFound)
					return
				}

				json.NewEncoder(w).Encode(body(room, vars["userID"]))
			}
		}

		srv.Mux().HandleFunc("/_matrix/federation/v1/make_join/{roomID}/{userID}", answer(
			func(room *federation.ServerRoom, userID string) interface{} {
				res, _ := federation.MakeRespMakeJoin(srv, room, userID)
				return res
			},
		)).Methods("GET")
		srv.Mux().HandleFunc("/_matrix/federation/v2/send_join/{roomID}/{eventID}", answer(
			func(room *federation.ServerRoom, _ string) interface{} {
				state := gomatrixserverlib.NewEventJSONsFromEvents(room.AllCurrentState())
				return fclient.RespSendJoin{Origin: srv.ServerName(), StateEvents: state, AuthEvents: state}
			},
		)).Methods("PUT")
	}
}
