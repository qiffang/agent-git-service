package metadb

import (
	"bytes"
	"encoding/json"
	"strings"

	"github.com/go-git/go-git/v5/plumbing"
	"github.com/ngaut/agent-git-service/internal/drive9/gateway"
)

type refEdit struct {
	branch string
	target plumbing.Hash
	force  bool
}

func refInput(method, branch string, body []byte) (refEdit, int) {
	if !json.Valid(body) || bytes.TrimSpace(body)[0] != '{' {
		return refEdit{}, 400
	}
	var sha string
	var force bool
	switch method {
	case "POST":
		var in struct{ Ref, SHA string }
		if decodePolicy(string(body), &in) != nil || !strings.HasPrefix(in.Ref, "refs/heads/") {
			return refEdit{}, 422
		}
		branch = strings.TrimPrefix(in.Ref, "refs/heads/")
		sha = in.SHA
	case "PATCH":
		var in struct {
			SHA   string
			Force bool
		}
		if decodePolicy(string(body), &in) != nil {
			return refEdit{}, 422
		}
		sha, force = in.SHA, in.Force
	default:
		return refEdit{}, 422
	}
	if !gateway.ValidShortBranch(branch) || len(sha) != 40 || strings.Trim(sha, "0123456789abcdef") != "" {
		return refEdit{}, 422
	}
	target := plumbing.NewHash(sha)
	if target.IsZero() {
		return refEdit{}, 422
	}
	return refEdit{branch, target, force}, 0
}
