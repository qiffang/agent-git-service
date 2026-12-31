package metadb

import (
	"encoding/json"
	"io"
	"regexp"
	"strings"
	"unicode/utf8"
)

// Disallow ambiguous keys and null members before typed decoding. Go's
// default decoder merges duplicates and matches field names case-insensitively.
func decodePolicy(raw string, dst any) error {
	if !utf8.ValidString(raw) || !json.Valid([]byte(raw)) {
		return errState
	}
	d := json.NewDecoder(strings.NewReader(raw))
	if err := checkJSON(d, 0); err != nil {
		return err
	}
	if _, err := d.Token(); err != io.EOF {
		return errState
	}
	d = json.NewDecoder(strings.NewReader(raw))
	d.DisallowUnknownFields()
	if d.Decode(dst) != nil {
		return errState
	}
	return nil
}
func checkJSON(d *json.Decoder, depth int) error {
	tok, err := d.Token()
	if err != nil || tok == nil || depth > 16 {
		return errState
	}
	delim, ok := tok.(json.Delim)
	if !ok {
		if v, ok := tok.(string); ok && strings.ContainsRune(v, utf8.RuneError) {
			return errState
		}
		return nil
	}
	seen := map[string]bool{}
	for d.More() {
		if delim == '{' {
			key, e := d.Token()
			k, ok := key.(string)
			if e != nil || !ok || seen[k] || strings.Trim(k, "abcdefghijklmnopqrstuvwxyz_") != "" {
				return errState
			}
			seen[k] = true
			// A rule's parameters are decoded separately according to its type.
			if depth == 1 && k == "parameters" {
				var raw json.RawMessage
				if d.Decode(&raw) != nil {
					return errState
				}
				continue
			}
		}
		if e := checkJSON(d, depth+1); e != nil {
			return e
		}
	}
	_, err = d.Token()
	return err
}

type actors struct {
	Users []string `json:"users"`
	Teams []string `json:"teams"`
	Apps  []string `json:"apps"`
}
type actor struct {
	login string
	teams []string
	role  repoRole
}

func (a actors) match(who actor) (active, matched bool, err error) {
	for _, names := range [][]string{a.Users, a.Apps} {
		for _, name := range names {
			if strings.TrimSpace(name) == "" {
				return false, false, errState
			}
			active = true
		}
	}
	for _, user := range a.Users {
		if strings.EqualFold(strings.TrimSpace(user), who.login) {
			return active, true, nil
		}
	}
	for _, team := range a.Teams {
		team = strings.TrimSpace(team)
		if team == "" {
			continue
		}
		active = true
		for _, slug := range who.teams {
			if strings.EqualFold(slug, team) {
				return active, true, nil
			}
		}
	}
	return active, false, nil
}

type statusRequirements struct {
	Strict   bool     `json:"strict"`
	Contexts []string `json:"contexts"`
	Checks   []struct {
		Context string `json:"context"`
		Name    string `json:"name"`
	} `json:"checks"`
}

func (s statusRequirements) contexts() (map[string]bool, error) {
	names := map[string]bool{}
	for _, v := range s.Contexts {
		names[strings.TrimSpace(v)] = true
	}
	for _, v := range s.Checks {
		n := v.Context
		if n == "" {
			n = v.Name
		}
		names[strings.TrimSpace(n)] = true
	}
	if names[""] {
		return nil, errState
	}
	return names, nil
}

type reviews struct {
	Count      int    `json:"required_approving_review_count"`
	CodeOwners bool   `json:"require_code_owner_reviews"`
	Dismiss    bool   `json:"dismiss_stale_reviews"`
	Bypass     actors `json:"bypass_pull_request_allowances"`
}

func configured(s string) bool { s = strings.TrimSpace(s); return s != "" && s != "null" }
func (b *branchGuard) parse(who actor, restriction, review, checks string) (map[string]bool, error) {
	var list actors
	var r reviews
	var s statusRequirements
	if configured(restriction) && decodePolicy(restriction, &list) != nil || configured(review) && decodePolicy(review, &r) != nil || r.Count < 0 || configured(checks) && decodePolicy(checks, &s) != nil {
		return nil, errState
	}
	var err error
	b.restricted, b.listed, err = list.match(who)
	if err != nil {
		return nil, err
	}
	b.needsReview = configured(review)
	_, b.reviewBypass, err = r.Bypass.match(who)
	if err != nil {
		return nil, err
	}
	names, err := s.contexts()
	b.strict, b.needsChecks = s.Strict, len(names) > 0
	return names, err
}

type patterns struct{ include, exclude []*regexp.Regexp }

func matchesAny(ps []*regexp.Regexp, ref string) bool {
	for _, p := range ps {
		if p.MatchString(ref) {
			return true
		}
	}
	return false
}
func (p patterns) matches(ref string) bool {
	return matchesAny(p.include, ref) && !matchesAny(p.exclude, ref)
}
func compilePattern(target, def, pat string) (*regexp.Regexp, error) {
	prefix := "refs/heads/"
	if target == "tag" {
		prefix = "refs/tags/"
	} else if target != "branch" {
		return nil, errState
	}
	switch pat {
	case "~ALL":
		pat = "**"
	case "~DEFAULT_BRANCH":
		if target != "branch" {
			return nil, errState
		}
		return regexp.Compile("^" + regexp.QuoteMeta(prefix+def) + "$")
	default:
		if pat == "" || strings.HasPrefix(pat, "~") || strings.ContainsAny(pat, "[]\\") || strings.Contains(pat, "***") {
			return nil, errState
		}
		if strings.HasPrefix(pat, "refs/") {
			if !strings.HasPrefix(pat, prefix) || pat == prefix {
				return nil, errState
			}
			pat = strings.TrimPrefix(pat, prefix)
		}
	}
	var expr strings.Builder
	expr.WriteString("^" + prefix)
	for len(pat) > 0 {
		switch {
		case strings.HasPrefix(pat, "**"):
			expr.WriteString(".*")
			pat = pat[2:]
		case pat[0] == '*':
			expr.WriteString("[^/]*")
			pat = pat[1:]
		case pat[0] == '?':
			expr.WriteString("[^/]")
			pat = pat[1:]
		default:
			n := strings.IndexAny(pat, "*?")
			if n < 0 {
				n = len(pat)
			}
			expr.WriteString(regexp.QuoteMeta(pat[:n]))
			pat = pat[n:]
		}
	}
	return regexp.Compile(expr.String() + "$")
}
func parsePatterns(target, def, raw string) (patterns, error) {
	var c struct {
		Ref struct {
			Include []string `json:"include"`
			Exclude []string `json:"exclude"`
		} `json:"ref_name"`
	}
	var p patterns
	if decodePolicy(raw, &c) != nil || len(c.Ref.Include) == 0 {
		return p, errState
	}
	for i, items := range [][]string{c.Ref.Include, c.Ref.Exclude} {
		for _, pat := range items {
			re, err := compilePattern(target, def, pat)
			if err != nil {
				return patterns{}, errState
			}
			if i == 0 {
				p.include = append(p.include, re)
			} else {
				p.exclude = append(p.exclude, re)
			}
		}
	}
	return p, nil
}
