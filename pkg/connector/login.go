// mautrix-linkedin - A Matrix-LinkedIn puppeting bridge.
// Copyright (C) 2025 Sumner Evans
//
// This program is free software: you can redistribute it and/or modify
// it under the terms of the GNU Affero General Public License as published by
// the Free Software Foundation, either version 3 of the License, or
// (at your option) any later version.
//
// This program is distributed in the hope that it will be useful,
// but WITHOUT ANY WARRANTY; without even the implied warranty of
// MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
// GNU Affero General Public License for more details.
//
// You should have received a copy of the GNU Affero General Public License
// along with this program.  If not, see <https://www.gnu.org/licenses/>.

package connector

import (
	"context"
	"fmt"
	"net/http"
	"strings"

	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/bridgev2/status"

	"go.mau.fi/mautrix-linkedin/pkg/linkedingo"
)

const FlowIDCookies = "cookies"

func (lc *LinkedInConnector) GetLoginFlows() []bridgev2.LoginFlow {
	return []bridgev2.LoginFlow{
		{
			Name:        "Cookies",
			Description: "Log in using cookies from linkedin.com",
			ID:          FlowIDCookies,
		},
		{
			Name:        "Email and password",
			Description: "Log in using your email/phone and password",
			ID:          FlowIDPassword,
		},
	}
}

func (l *LinkedInConnector) CreateLogin(ctx context.Context, user *bridgev2.User, flowID string) (bridgev2.LoginProcess, error) {
	switch flowID {
	case FlowIDPassword:
		return newPasswordLogin(user, l), nil
	case FlowIDCookies:
		return &CookieLogin{user: user, main: l}, nil
	default:
		return nil, bridgev2.ErrInvalidLoginFlowID
	}
}

type CookieLogin struct {
	user *bridgev2.User
	main *LinkedInConnector
	// linkLogin is the link credential of this sign-in (see link.go).
	linkLogin string
}

var (
	CookieLoginStepIDCookies  = "fi.mau.linkedin.login.enter_cookies"
	CookieLoginStepIDComplete = "fi.mau.linkedin.login.complete"

	CookieLoginCookieHeaderField    = "fi.mau.linkedin.login.cookie_header"
	CookieLoginXLITrackField        = "fi.mau.linkedin.login.x_li_track"
	CookieLoginXLIPageInstanceField = "fi.mau.linkedin.login.x_li_page_instance"
)

var _ bridgev2.LoginProcessCookies = (*CookieLogin)(nil)

// ErrLoginInUse is CommSync's answer when the LinkedIn account is already
// signed in on another Matrix user.
var ErrLoginInUse = bridgev2.RespError{
	ErrCode:    "FI.MAU.LINKEDIN.LOGIN_IN_USE",
	Err:        "This LinkedIn account is already signed in on another user.",
	StatusCode: http.StatusConflict,
}

const cookieLoginBrowserHeaderPrefix = "fi.mau.linkedin.login.header."

var browserHeaderNames = []string{
	"User-Agent",
	"Sec-Ch-Ua",
	"Sec-Ch-Ua-Platform",
	"Sec-Ch-Ua-Mobile",
	"Sec-Ch-Prefers-Color-Scheme",
}

func (c *CookieLogin) Cancel() {}

func (c *CookieLogin) Start(ctx context.Context) (*bridgev2.LoginStep, error) {
	step := &bridgev2.LoginStep{
		Type:         bridgev2.LoginStepTypeCookies,
		StepID:       CookieLoginStepIDCookies,
		Instructions: "Enter a JSON object with your cookies, or a cURL command copied from browser devtools. It is recommended that you use a tab opened in Incognito/Private browsing mode and close the browser **before** pasting the cookies.",
		CookiesParams: &bridgev2.LoginCookiesParams{
			URL:       "https://linkedin.com/login",
			ExtractJS: fmt.Sprintf(`Promise.resolve({%q: navigator.userAgent})`, cookieLoginBrowserHeaderPrefix+"user-agent"),
			// Keep the webview open until the feed loads so it doesn't close
			// before the user finishes 2FA.
			WaitForURLPattern: `^https://www\.linkedin\.com/feed.*$`,
			Fields: []bridgev2.LoginCookieField{
				{
					ID:       CookieLoginCookieHeaderField,
					Required: true,
					Sources: []bridgev2.LoginCookieFieldSource{
						{
							Type:            bridgev2.LoginCookieTypeRequestHeader,
							Name:            "Cookie",
							RequestURLRegex: "https://www.linkedin.com",
						},
					},
					Pattern: `\bJSESSIONID=[^;]+`,
				},
				{
					ID:       CookieLoginXLITrackField,
					Required: true,
					Sources: []bridgev2.LoginCookieFieldSource{
						{
							Type:            bridgev2.LoginCookieTypeRequestHeader,
							Name:            "X-LI-Track",
							RequestURLRegex: "https://www.linkedin.com",
						},
					},
					Pattern: "clientVersion",
				},
				{
					ID:       CookieLoginXLIPageInstanceField,
					Required: true,
					Sources: []bridgev2.LoginCookieFieldSource{
						{
							Type:            bridgev2.LoginCookieTypeRequestHeader,
							Name:            "X-LI-Page-Instance",
							RequestURLRegex: "https://www.linkedin.com",
						},
					},
					Pattern: "urn:li:page",
				},
			},
		},
	}
	for _, name := range browserHeaderNames {
		field := bridgev2.LoginCookieField{
			ID: cookieLoginBrowserHeaderPrefix + strings.ToLower(name),
			Sources: []bridgev2.LoginCookieFieldSource{{
				Type:            bridgev2.LoginCookieTypeRequestHeader,
				Name:            name,
				RequestURLRegex: `^https://www\.linkedin\.com/`,
			}},
		}
		if name == "User-Agent" {
			field.Sources = append(field.Sources, bridgev2.LoginCookieFieldSource{
				Type: bridgev2.LoginCookieTypeSpecial,
				Name: field.ID,
			})
		}
		step.CookiesParams.Fields = append(step.CookiesParams.Fields, field)
	}
	return step, nil
}

func (c *CookieLogin) SubmitCookies(ctx context.Context, cookies map[string]string) (*bridgev2.LoginStep, error) {
	jar, err := linkedingo.NewJarFromCookieHeader(cookies[CookieLoginCookieHeaderField])
	if err != nil {
		return nil, err
	}
	if linkLogin := cookies[LinkLoginField]; linkLogin != "" {
		c.linkLogin = linkLogin
	}

	pageInstance := cookies[CookieLoginXLIPageInstanceField]
	xLiTrack := cookies[CookieLoginXLITrackField]
	headers := make(http.Header)
	for _, name := range browserHeaderNames {
		if value := cookies[cookieLoginBrowserHeaderPrefix+strings.ToLower(name)]; value != "" {
			headers.Set(name, value)
		}
	}

	return c.main.completeLinkedInLogin(ctx, c.user, jar, pageInstance, xLiTrack, headers, c.linkLogin)
}

// newUserLoginMetadata is the metadata of a new login. CommSync: it keeps the
// link credential, so that the client has it after a restart.
func newUserLoginMetadata(jar *linkedingo.StringCookieJar, pageInstance, xLiTrack string, headers http.Header, linkLogin string) *UserLoginMetadata {
	return &UserLoginMetadata{
		Cookies:         jar,
		XLIPageInstance: pageInstance,
		XLITrack:        xLiTrack,
		BrowserHeaders:  headers,
		LinkLogin:       linkLogin,
	}
}

// completeLinkedInLogin checks the session and saves the login. CommSync: the
// check goes through the link gateway with linkLogin, and the login keeps
// linkLogin. The browser headers are a record only: the computer that makes
// the requests sets its own.
func (lc *LinkedInConnector) completeLinkedInLogin(ctx context.Context, user *bridgev2.User, jar *linkedingo.StringCookieJar, pageInstance, xLiTrack string, headers http.Header, linkLogin string) (*bridgev2.LoginStep, error) {
	loginClient := linkedingo.NewClient(ctx, linkedingo.NewURN(""), jar, lc.linkTransport(linkLogin), pageInstance, xLiTrack, "", linkedingo.Handlers{})
	profile, err := loginClient.GetCurrentUserProfile(ctx)
	if err != nil {
		return nil, wrapLinkedInLoginError(err)
	}
	if profile.MiniProfile.EntityURN.ID() == "" {
		return nil, ErrLoginBadCookies
	}

	remoteName := fmt.Sprintf("%s %s", profile.MiniProfile.FirstName, profile.MiniProfile.LastName)
	// CommSync: one LinkedIn account belongs to one Matrix user. A second
	// sign-in from another user is refused, instead of taking the login away.
	loginID := networkid.UserLoginID(profile.MiniProfile.EntityURN.ID())
	if existing, err := lc.Bridge.GetExistingUserLoginByID(ctx, loginID); err != nil {
		return nil, fmt.Errorf("failed to check for an existing login: %w", err)
	} else if existing != nil && existing.UserMXID != user.MXID {
		return nil, ErrLoginInUse
	}
	ul, err := user.NewLogin(
		ctx,
		&database.UserLogin{
			ID:         networkid.UserLoginID(profile.MiniProfile.EntityURN.ID()),
			Metadata:   newUserLoginMetadata(jar, pageInstance, xLiTrack, headers, linkLogin),
			RemoteName: remoteName,
			RemoteProfile: status.RemoteProfile{
				Name: remoteName,
				// Avatar: mxcURI,
			},
		},
		&bridgev2.NewLoginParams{
			DeleteOnConflict: false,
		},
	)
	if err != nil {
		return nil, fmt.Errorf("failed to save new login: %w", err)
	}
	ul.Client.Connect(ul.Log.WithContext(lc.Bridge.BackgroundCtx))

	return &bridgev2.LoginStep{
		Type:           bridgev2.LoginStepTypeComplete,
		StepID:         CookieLoginStepIDComplete,
		Instructions:   fmt.Sprintf("Successfully logged in as %s", remoteName),
		CompleteParams: &bridgev2.LoginCompleteParams{UserLoginID: ul.ID, UserLogin: ul},
	}, nil
}
