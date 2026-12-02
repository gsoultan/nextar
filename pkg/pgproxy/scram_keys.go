// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package pgproxy

// scramKeys is what a client proved when it signed in, kept so the proxy can
// sign in to PostgreSQL as that client without ever having had its password.
//
// SCRAM's proof is ClientKey XOR HMAC(StoredKey, AuthMessage). A server that
// holds the verifier recovers ClientKey from it to check it, and ClientKey with
// the verifier is exactly what the client side of a new exchange needs — with
// the same salt and iteration count, which a verifier read from the server
// itself has. PgBouncer's auth_query pass-through rests on the same property.
//
// ClientKey is a working credential for that role until its password changes.
// It lives in memory, in the pool that signs in with it, and is never written,
// logged or put in an error.
type scramKeys struct {
	verifier  verifier
	clientKey []byte
}
