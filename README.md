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
the commits below on top of upstream commit
[c79135a](https://github.com/mautrix/linkedin/commit/c79135a23c50358d3b4547c2ae4712099ea0158a).
Each change is one commit. The code stays under the AGPL-3.0 license of the
upstream project.

1. **Single-quoted sign-in page data.** A cherry-pick of upstream
   [PR #143](https://github.com/mautrix/linkedin/pull/143), by its author.
2. **The `commsync/direct` route.**
   `POST /_matrix/provision/v3/commsync/direct/{identifier}` finds the direct
   conversation with a member, or opens a pending room. The first text
   message in that room starts the LinkedIn conversation. The upstream
   `create_dm` route sends the text "New chat" to the person, and this route
   sends nothing. The lookup uses code from upstream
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
   - The bridge sets `bridge.cleanup_on_logout.enabled` to false when it
     starts, and logs a warning when the config had it on. A logout cleanup
     can delete the portals of the login and their message rows. CommSync
     calls the route right after a sign-out, so with a cleanup the route
     would always answer `{"delivered": false}`.

The gateway and the program on the computer are not part of this
repository.
