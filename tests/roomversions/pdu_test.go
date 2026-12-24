package tests

import (
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"slices"
	"testing"

	"github.com/matrix-org/gomatrixserverlib"
	"github.com/tidwall/gjson"
	"github.com/tidwall/sjson"

	"github.com/matrix-org/complement/federation"
	"github.com/matrix-org/complement/must"
)

// referenceID computes the ID the PDU has in the room version: in 1 and 2 the
// one it carries, from 3 on its reference hash, which 3 writes in standard
// base64 and later versions in the URL-safe alphabet.
func referenceID(t *testing.T, ver gomatrixserverlib.RoomVersion, pdu json.RawMessage) string {
	t.Helper()

	if ver == gomatrixserverlib.RoomVersionV1 || ver == gomatrixserverlib.RoomVersionV2 {
		return gjson.GetBytes(pdu, "event_id").Str
	}

	hash := sha256.Sum256(signable(t, ver, pdu))
	if ver == gomatrixserverlib.RoomVersionV3 {
		return "$" + base64.RawStdEncoding.EncodeToString(hash[:])
	}

	return "$" + base64.RawURLEncoding.EncodeToString(hash[:])
}

// contentHash computes the hash a PDU carries of its own content.
func contentHash(t *testing.T, pdu json.RawMessage) string {
	t.Helper()

	hash := sha256.Sum256(canonical(t, without(t, pdu, "hashes", "signatures", "unsigned")))
	return base64.RawStdEncoding.EncodeToString(hash[:])
}

// signable returns the bytes that a PDU's signatures and its reference hash both
// cover: what redaction in the room version leaves, less the signatures.
func signable(t *testing.T, ver gomatrixserverlib.RoomVersion, pdu json.RawMessage) []byte {
	t.Helper()

	redacted, err := gomatrixserverlib.MustGetRoomVersion(ver).RedactEventJSON(pdu)
	must.NotError(t, "failed to redact the PDU", err)

	return canonical(t, without(t, redacted, "signatures", "unsigned"))
}

// without returns the PDU's top-level fields other than these.
func without(t *testing.T, pdu json.RawMessage, keys ...string) map[string]json.RawMessage {
	t.Helper()

	var fields map[string]json.RawMessage
	must.NotError(t, "failed to read the PDU", json.Unmarshal(pdu, &fields))
	for _, key := range keys {
		delete(fields, key)
	}

	return fields
}

// canonical writes the value as canonical JSON, leaving its numbers alone.
func canonical(t *testing.T, value interface{}) json.RawMessage {
	t.Helper()

	raw, err := json.Marshal(value)
	must.NotError(t, "failed to write JSON", err)
	sorted, err := gomatrixserverlib.CanonicalJSON(raw)
	must.NotError(t, "failed to canonicalise JSON", err)

	return sorted
}

// mustRefer checks that the PDU refers to earlier events, and that each reference
// is valid.
func mustRefer(t *testing.T, pdu gjson.Result, valid func(ref gjson.Result) bool) {
	t.Helper()

	for _, field := range []string{"prev_events", "auth_events"} {
		refs := pdu.Get(field)
		invalid := func(ref gjson.Result) bool { return !valid(ref) }
		if !refs.IsArray() || len(refs.Array()) == 0 || slices.ContainsFunc(refs.Array(), invalid) {
			t.Errorf("%s does not have the form of the room version: %s", field, refs.Raw)
		}
	}
}

// checkHashVectors checks the hashes these tests compute against an event a real
// homeserver sent, whose reference hash is written differently in the two base64
// alphabets.
func checkHashVectors(t *testing.T) {
	t.Helper()

	pdu := json.RawMessage(`{
		"auth_events": [
			"$gbHO7IPUHybc7ULFnT7P0r3iWlZFHGmr6zBfEYCUyKw",
			"$hy1eZFYcgNxMFNNBgCD5fyOzyWRcBkxfNcrUI5ZpZlE",
			"$Nt_z68EwFfPqBeHjzEHGsp461Z4EfNEzR-KH5bOYdOY"
		],
		"content": {"body": "invited people can see history", "m.mentions": {}, "msgtype": "m.text"},
		"depth": 24,
		"hashes": {"sha256": "FoYV1w3TW/B2mVT0gX2/BZKpCwrrvGXqXFdUhN9LZYU"},
		"origin": "localhost:8008",
		"origin_server_ts": 1731769874137,
		"prev_events": ["$4FbpZrgPQTwoLD9H5y7jcikucCypUOn78mXhQX7WliY"],
		"room_id": "!DHmIIVvxFASSFgDGzr:localhost:8008",
		"sender": "@tester_b:localhost:8008",
		"signatures": {},
		"type": "m.room.message",
		"unsigned": {"age_ts": 1731769874137}
	}`)

	must.Equal(t, contentHash(t, pdu), "FoYV1w3TW/B2mVT0gX2/BZKpCwrrvGXqXFdUhN9LZYU", "content hash")
	must.Equal(t, referenceID(t, "3", pdu), "$zRz9jjiT9wZc3Hl9ij/74aCmTjqV3YMlj9sj3Uqxg6o", "event ID in room version 3")
	must.Equal(t, referenceID(t, "4", pdu), "$zRz9jjiT9wZc3Hl9ij_74aCmTjqV3YMlj9sj3Uqxg6o", "event ID in room version 4")
	if t.Failed() {
		t.Fatal("the hashes these tests compute are wrong, so no homeserver was tested")
	}
}

// craft builds the sender's next event in the room, applies the edit to its
// top-level fields, and hashes and signs the outcome as the remote. It returns
// the event ID and the PDU, and does not add the event to the room.
//
// The event given must be one the stock builder accepts: what it would refuse or
// rewrite belongs in the edit. A number keeps the text the edit gives it. Write
// it as any JSON library would print it, 50.5 and not 5.05e1, as signatures are
// checked over a reprinted copy.
func (r *remote) craft(
	t *testing.T,
	room *federation.ServerRoom,
	ev federation.Event,
	edit func(event map[string]json.RawMessage),
) (string, json.RawMessage) {
	t.Helper()

	event := without(t, r.MustCreateEvent(t, room, ev).JSON(), "hashes", "signatures", "unsigned")
	edit(event)
	event["hashes"] = canonical(t, map[string]string{"sha256": contentHash(t, canonical(t, event))})

	signature := ed25519.Sign(r.Priv, signable(t, room.Version, canonical(t, event)))
	event["signatures"] = canonical(t, map[string]map[string]string{
		string(r.ServerName()): {string(r.KeyID): base64.RawStdEncoding.EncodeToString(signature)},
	})

	pdu := canonical(t, event)
	return referenceID(t, room.Version, pdu), pdu
}

// countersign adds the remote's signature to a PDU that another server made,
// for an event that two servers must sign.
func (r *remote) countersign(t *testing.T, ver gomatrixserverlib.RoomVersion, pdu json.RawMessage) json.RawMessage {
	t.Helper()

	signature := base64.RawStdEncoding.EncodeToString(ed25519.Sign(r.Priv, signable(t, ver, pdu)))
	path := "signatures." + gjson.Escape(string(r.ServerName())) + "." + gjson.Escape(string(r.KeyID))
	signed, err := sjson.SetBytes(pdu, path, signature)
	must.NotError(t, "failed to add a signature", err)

	return canonical(t, json.RawMessage(signed))
}
