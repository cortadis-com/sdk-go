package cortadis

import "context"

// OwnerClient manages agents, their tokens and connected apps, API keys and apps: the
// client for automation and deploy scripts. A running agent uses NewAgent (or NewClient)
// with its own cta_ token instead.
//
// With an API key (cdk_...) it reaches agents (agents:read, agents:write), agent tokens
// (tokens:mint) and an agent's connected apps (agents:read). Keys and apps themselves
// need a person's session token: an API key can't manage keys or apps.
//
// It embeds a Client, so the token helpers (IssueToken, RotateToken, ...) and the full
// generated API are there too.
type OwnerClient struct {
	*Client
}

// NewOwnerClient returns an owner client that authenticates with an API key (cdk_...)
// or a person's session token.
func NewOwnerClient(token string, opts ...Option) (*OwnerClient, error) {
	c, err := NewClient(token, opts...)
	if err != nil {
		return nil, err
	}
	return &OwnerClient{Client: c}, nil
}

// Agents lists your agents.
func (o *OwnerClient) Agents(ctx context.Context) ([]AgentListItem, error) {
	r, err := o.API.ListAgentsWithResponse(ctx)
	if err != nil {
		return nil, err
	}
	list, err := deref(r.JSON200)
	return list.Agents, err
}

// Agent gets one of your agents.
func (o *OwnerClient) Agent(ctx context.Context, id AgentID) (AgentView, error) {
	r, err := o.API.GetAgentWithResponse(ctx, id)
	if err != nil {
		return AgentView{}, err
	}
	return deref(r.JSON200)
}

// CreateAgent makes an agent, @<you>/<name>. Mint it a token with IssueToken.
func (o *OwnerClient) CreateAgent(ctx context.Context, body CreateAgent) (AgentView, error) {
	r, err := o.API.CreateAgentWithResponse(ctx, body)
	if err != nil {
		return AgentView{}, err
	}
	return deref(r.JSON201)
}

// AgentApps lists the apps people have connected to an agent.
func (o *OwnerClient) AgentApps(ctx context.Context, id AgentID) ([]AgentAppView, error) {
	r, err := o.API.ListAgentAppsWithResponse(ctx, id)
	if err != nil {
		return nil, err
	}
	list, err := deref(r.JSON200)
	return list.Apps, err
}

// DisconnectApp disconnects an app from an agent: its tokens stop working at once.
func (o *OwnerClient) DisconnectApp(ctx context.Context, id AgentID, app AppID) error {
	_, err := o.API.DisconnectAgentAppWithResponse(ctx, id, app)
	return err
}

// Keys lists your API keys and your orgs', revoked ones included. Never the secrets.
// Needs a session token.
func (o *OwnerClient) Keys(ctx context.Context) ([]APIKeyView, error) {
	r, err := o.API.ListKeysWithResponse(ctx)
	if err != nil {
		return nil, err
	}
	list, err := deref(r.JSON200)
	return list.Keys, err
}

// CreateKey makes an API key. Its Secret is shown once. Needs a session token.
func (o *OwnerClient) CreateKey(ctx context.Context, body CreateKey) (CreatedKey, error) {
	r, err := o.API.CreateKeyWithResponse(ctx, body)
	if err != nil {
		return CreatedKey{}, err
	}
	return deref(r.JSON201)
}

// RevokeKey stops an API key at once. Needs a session token.
func (o *OwnerClient) RevokeKey(ctx context.Context, id APIKeyID) error {
	_, err := o.API.RevokeKeyWithResponse(ctx, id)
	return err
}

// Apps lists your apps and your orgs'. Needs a session token.
func (o *OwnerClient) Apps(ctx context.Context) ([]AppView, error) {
	r, err := o.API.ListAppsWithResponse(ctx)
	if err != nil {
		return nil, err
	}
	list, err := deref(r.JSON200)
	return list.Apps, err
}

// App gets one app. Needs a session token.
func (o *OwnerClient) App(ctx context.Context, id AppID) (AppView, error) {
	r, err := o.API.GetAppWithResponse(ctx, id)
	if err != nil {
		return AppView{}, err
	}
	return deref(r.JSON200)
}

// CreateApp makes an app. A confidential one comes with its ClientSecret, shown once.
// Needs a session token.
func (o *OwnerClient) CreateApp(ctx context.Context, body CreateApp) (AppCreated, error) {
	r, err := o.API.CreateAppWithResponse(ctx, body)
	if err != nil {
		return AppCreated{}, err
	}
	return deref(r.JSON201)
}

// UpdateApp edits an app: what is set replaces what is there. Needs a session token.
func (o *OwnerClient) UpdateApp(ctx context.Context, id AppID, body UpdateApp) (AppView, error) {
	r, err := o.API.UpdateAppWithResponse(ctx, id, body)
	if err != nil {
		return AppView{}, err
	}
	return deref(r.JSON200)
}

// DeleteApp deletes an app: every connection ends and its tokens stop working. Needs a
// session token.
func (o *OwnerClient) DeleteApp(ctx context.Context, id AppID) error {
	_, err := o.API.DeleteAppWithResponse(ctx, id)
	return err
}

// RotateAppSecret gives a confidential app a new secret; the old one stops at once.
// Needs a session token.
func (o *OwnerClient) RotateAppSecret(ctx context.Context, id AppID) (AppCreated, error) {
	r, err := o.API.RotateAppSecretWithResponse(ctx, id)
	if err != nil {
		return AppCreated{}, err
	}
	return deref(r.JSON200)
}
