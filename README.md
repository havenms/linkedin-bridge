# mautrix-linkedin
A Matrix-LinkedIn puppeting bridge.

## Documentation
All setup and usage instructions are located on [docs.mau.fi]. Some quick links:

[docs.mau.fi]: https://docs.mau.fi/bridges/go/linkedin/index.html

* [Bridge setup](https://docs.mau.fi/bridges/go/setup.html?bridge=linkedin)
  (or [with Docker](https://docs.mau.fi/bridges/general/docker-setup.html?bridge=linkedin))
* Basic usage: [Authentication](https://docs.mau.fi/bridges/go/linkedin/authentication.html)

### Features & Roadmap

[ROADMAP.md](ROADMAP.md) contains a general overview of what is supported by the bridge.

## Discussion
Matrix room: [#linkedin:maunium.net](https://matrix.to/#/#linkedin:maunium.net)

## CommSync changes
This is the CommSync fork of mautrix-linkedin. The `commsync` branch adds
the changes below on top of upstream commit
[5f7b5dc](https://github.com/mautrix/linkedin/commit/5f7b5dc027d53326e9158fade7da886e85a7017f).
Before 2026-12-14 the branch sat on upstream commit c79135a, with one
commit per change. The commit "Move to upstream 5f7b5dc" brings the tree to
the new base in one step, so the history of the branch stays as it was. The
code stays under the AGPL-3.0 license of the upstream project.

1. **The new LinkedIn sign-in page.** Upstream
   [PR #165](https://github.com/mautrix/linkedin/pull/165) (two commits, by
   its author, open upstream). LinkedIn now packs the actions of the
   `/login` page as compact protobuf in React Flight text rows. Without it,
   about one visitor in three cannot sign in with a password. The
   single-quoted page data (upstream PR #143) is now in upstream itself.
1a. **The V2 password encryption.** When the password field carries a
   `PasswordEncryptionData` component (scheme
   `EncryptionScheme_AES_GCM_RSA_2048_OAEP_SHA256_V2`), the bridge encrypts
   the password as LinkedIn's web client does: RSA-OAEP-SHA256 wraps a random
   AES-256 key, and AES-GCM with the page nonce encrypts the nonce timestamp
   and the password. An unknown scheme or incomplete data stops the sign-in
   before anything is sent. This change is meant for upstream.
2. **The `commsync/direct` route.**
   `POST /_matrix/provision/v3/commsync/direct/{identifier}` finds the direct
   conversation with a member, or opens a pending room. The first text
   message in that room starts the LinkedIn conversation. The upstream
   `create_dm` route sends the text "New chat" to the person, and this route
   sends nothing. The lookup uses `GetConversationsByRecipient`,
   which upstream merged in
   [PR #107](https://github.com/mautrix/linkedin/pull/107).
3. **One LinkedIn account on one Matrix user.** A sign-in to an account that
   another Matrix user holds gets HTTP 409 with
   `FI.MAU.LINKEDIN.LOGIN_IN_USE`. Upstream deletes the login of the other
   user instead.
4. **Every LinkedIn request goes through a link gateway.** The bridge sends
   each request to the plain-HTTP endpoint `ANY /v1/fetch` of a gateway,
   with two headers: `X-Link-Login` (the credential of the login) and
   `X-Link-Url` (the LinkedIn URL). A program on the person's own computer
   makes the HTTPS request, so the traffic leaves from that computer.
   - The transport is the shared Go module
     [`github.com/havenms/bridge-linktransport`](https://github.com/havenms/bridge-linktransport)
     (AGPL-3.0), which every CommSync bridge uses.
     `pkg/linkedingo/linktransport.go` keeps the names that the bridge
     calls.
   - Set the gateway in `network.link_gateway_url`. When it is empty, every
     LinkedIn request fails. The bridge has no direct path to LinkedIn.
     Plain `http://` is for a loopback address only.
   - A sign-in carries the credential in the extra field
     `commsync_link_login`, next to the other fields of its first step. A
     credential with a blank or a control character is refused before any
     request.
   - The bridge sends no `User-Agent` and no client hints.
   - The gateway marks every LinkedIn answer with `X-Link-Upstream: 1`. An
     answer with an `X-Link-Error` header, an answer with neither header,
     and a body that breaks after the head are transport errors. They never
     sign a login out.
   - Only a refusal from before a connection to LinkedIn opened proves that
     nothing left. A GET or a HEAD with such a refusal tries again up to
     three times. A write never tries again.
   - One login has at most 12 requests in flight.
   - Sign-in and provisioning calls answer `COM.COMMSYNC.LINK_UNAVAILABLE`,
     with the gateway code in `com.commsync.link_error`. A message send
     status says "CommSync Link unavailable" when nothing left (reason
     `device_offline` when no computer is online), or "CommSync Link
     interrupted" when the message may have left.
   - When the link cannot fetch the details of a media file, the message
     comes through without them. When it cannot fetch a GIF, the message
     comes through with the title of the GIF.
   - A retry sends a copy of the request headers, so the cookies go once.

5. **The result of each send.** CommSync reads the
   `com.beeper.message_send_status` event of every send.
   - The bridge sets `matrix.message_status_events` to true when it starts,
     and logs a warning when the config had it off. Upstream sends no status
     event when the setting is off.
   - `GET /_matrix/provision/v3/commsync/message?event_id=<Matrix event ID>`
     tells CommSync if LinkedIn took a send. It reads the message table of
     the bridge only, and never sends a request to LinkedIn. It answers
     `{"delivered": true, "at": <ms>}` only when three things are true. A
     row with a LinkedIn message ID exists for the event. The user who asks
     sent the event. That user holds the login of the conversation. Every
     other case answers `{"delivered": false}`. The route has the same auth
     as the other provisioning routes.
   - CommSync calls the route for a send that has no status event after
     60 s. A status event can go missing, because bridgev2 keeps it in
     memory until it goes out, and a restart loses it.
   - The bridge sets every `bridge.cleanup_on_logout.bad_credentials`
     action to `nothing` when it starts, and logs a warning when the config
     had another action. A cleanup can delete the portals of the login and
     their message rows. CommSync calls the route right after a session
     loss (bad credentials), so with a cleanup there the route would always
     answer `{"delivered": false}`. A manual logout keeps the cleanup of
     the config: CommSync logs a login out only when a person removes the
     line, and then purges the rest of the login.

6. **Your own messages in a read-only conversation.** Upstream (#162) sets
   the send level of a conversation with replies disabled to 75, and gives
   your own member entry level 50. bridgev2 gives that level to your
   Matrix user and to your own ghost. With no double puppet, your own
   ghost sends your own messages, so the backfill stopped at your first
   own message with `M_FORBIDDEN`, and the later messages of that batch
   did not come through. Now your own ghost gets level 75, and your Matrix
   user keeps level 50, so the conversation stays read-only for you.

7. **A safety net for incoming messages** (`pkg/connector/catchup.go`).
   Upstream asks LinkedIn for changed conversations only on Connect and on
   each reconnect of the realtime stream. A catch-up also backfills a
   conversation only when its newest message is new. So a reply that the
   stream missed was lost for good when a later message of your own got
   into the database first.
   - One loop for each login runs the catch-up every 5 minutes, and at once
     on each reconnect of the stream. After a failure it tries again after
     30 s, and the wait doubles up to 5 minutes.
   - Each catch-up reads the 20 newest messages of each changed
     conversation, and brings each message that the database does not
     hold. The first catch-up after Connect also reads the conversations
     with a message in the last 30 days (at most 25). Every later run
     does this too, until one run of it succeeds, so a computer that is
     asleep when the bridge starts does not lose it.
   - A message that this repair brings, and that is older than 6 hours,
     carries `com.commsync.history: true` in its content.
   - When the repair brings a message that the stream had to deliver, the
     bridge logs a warning, and the bridge state of the login carries
     `com.commsync.incoming` with `missed_by_stream` and `last_missed_at`.
   - A changed conversation that is not in the inbox gets one warning in the
     log, because the sync leaves it out.

The gateway and the program on the computer are not part of this
repository.
