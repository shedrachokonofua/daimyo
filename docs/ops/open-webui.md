# Open WebUI → Daimyo (M6 sessions)

How a signed-in Open WebUI user reaches a Daimyo org through the MCP tool
server, so a phone conversation holds a session. Verified against Open WebUI
v0.11.4 (tag `v0.11.4`, commit `8bd8b4fa`).

## How the token gets forwarded

`TOOL_SERVER_CONNECTIONS` entries with `type: mcp` are matched by
`info.id` (`connect_mcp_server` in `backend/open_webui/utils/middleware.py`).
The bearer token is chosen by `auth_type` in `build_tool_server_headers`
(`backend/open_webui/utils/tools.py`) and sent as the `Authorization` header
of the Streamable HTTP client:

| `auth_type` | token sent |
|---|---|
| `bearer` | the connection's static `key` |
| `session` | `request.state.token.credentials` — the token of the Open WebUI session itself, which for an OIDC login is **not** the upstream access token |
| `system_oauth` | the signed-in user's upstream OAuth access token |
| `oauth_2.1`, `oauth_2.1_static` | a separately registered MCP OAuth client's token |
| `none` | no `Authorization` header |

`system_oauth` reads `__oauth_token__`, which the chat middleware fills from
`get_system_oauth_token`: the `oauth_session_id` cookie selects the user's
OAuth session (`OAuthManager.get_oauth_token` in
`backend/open_webui/utils/oauth.py`), and a request without the cookie falls
back to the user's most recent non-MCP session. The access token is refreshed
against the provider's token endpoint when it is within five minutes of
expiry, so the forwarded token stays live. That is the auth type a Daimyo
connection needs: Daimyo validates the org issuer's access token, audience
included.

`config.access_grants` decides who may use the connection
(`has_connection_access`): no grants means admin-only, and a grant is
`{"principal_type": "user"|"group", "principal_id": "<id>"|"*", "permission": "read"}`.

## Connection entry

Added to the `TOOL_SERVER_CONNECTIONS` list in `tofu/home/kubernetes/openwebui.tf`
(`local.openwebui_tool_server_connections`):

```json
{
  "type": "mcp",
  "url": "https://daimyo.home.shdr.ch/mcp?org=personal",
  "spec_type": "url",
  "spec": "",
  "path": "openapi.json",
  "auth_type": "system_oauth",
  "key": "",
  "config": {
    "enable": true,
    "access_grants": [
      {"principal_type": "user", "principal_id": "<openwebui admin user id>", "permission": "read"}
    ]
  },
  "info": {"id": "daimyo", "name": "Daimyo", "description": "Daimyo sessions"}
}
```

The admin user's id is the Open WebUI user id (a UUID), not the Keycloak
subject. `?org=personal` selects the org: the MCP endpoint takes the org from
that query parameter.

## Keycloak audience mapper

Daimyo's org `personal` trusts issuer `https://auth.shdr.ch/realms/aether`
with audience `daimyo` and `requiredClaims: {preferred_username: shdrch}`.
Open WebUI's client (`client_id` `openwebui`, `OAUTH_CLIENT_ID`) puts no
audience in its access tokens, so the token it forwards is rejected until the
client grows the same mapper `daimyo_smoke_audience` uses
(`tofu/home/keycloak.tf`):

```hcl
resource "keycloak_openid_audience_protocol_mapper" "openwebui_daimyo_audience" {
  realm_id  = keycloak_realm.aether.id
  client_id = keycloak_openid_client.openwebui.id
  name      = "daimyo-audience"

  included_client_audience = keycloak_openid_client.daimyo.client_id
  add_to_access_token      = true
}
```

The user then re-logins (or waits for one refresh) so the stored access token
carries `aud` including `daimyo`.

## Agent

The personal org needs an Agent CR for the notes agent
(`deploy/examples/notes-agent.yaml`): image
`registry.gitlab.home.shdr.ch/so/daimyo/notes-agent@<digest>`, sessions
enabled, operation `note`. A passing attestation for the digest has to be
posted to org `personal` before the revision goes Ready.
