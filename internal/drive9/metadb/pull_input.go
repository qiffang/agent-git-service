package metadb

import (
	"bytes"
	"encoding/json"
	"math"
	"net/url"
	"strconv"
	"strings"

	"github.com/ngaut/agent-git-service/internal/drive9/gateway"
)

type pullInput struct {
	Title, Body, Head, Base string
	HeadRepo                *string `json:"head_repo"`
}

func parsePull(body []byte, owner, repo string) (pullInput, int) {
	if !json.Valid(body) || bytes.TrimSpace(body)[0] != '{' {
		return pullInput{}, 400
	}
	var in pullInput
	if decodePolicy(string(body), &in) != nil || strings.ContainsAny(in.Title, "\x00\r\n") || strings.ContainsRune(in.Body, 0) || len(in.Body) > 65536 {
		return pullInput{}, 422
	}
	in.Title = strings.TrimSpace(in.Title)
	if len(in.Title) == 0 || len(in.Title) > 256 || in.HeadRepo != nil && *in.HeadRepo != repo && *in.HeadRepo != owner+"/"+repo {
		return pullInput{}, 422
	}
	if name, branch, ok := strings.Cut(in.Head, ":"); ok {
		if name != owner {
			return pullInput{}, 422
		}
		in.Head = branch
	}
	if !gateway.ValidShortBranch(in.Head) || !gateway.ValidShortBranch(in.Base) || in.Head == in.Base {
		return pullInput{}, 422
	}
	return in, 0
}

type mergeInput struct {
	Title   *string `json:"commit_title"`
	Message *string `json:"commit_message"`
	SHA     *string `json:"sha"`
	Method  *string `json:"merge_method"`
}

func parseMerge(body []byte) (mergeInput, int) {
	if !json.Valid(body) || bytes.TrimSpace(body)[0] != '{' {
		return mergeInput{}, 400
	}
	var in mergeInput
	if decodePolicy(string(body), &in) != nil ||
		in.Method != nil && *in.Method != "merge" ||
		in.Title != nil && (len(*in.Title) > 256 || strings.ContainsAny(*in.Title, "\x00\r\n")) ||
		in.Message != nil && (len(*in.Message) > 32768 || strings.ContainsRune(*in.Message, 0)) ||
		in.SHA != nil && (len(*in.SHA) != 40 || strings.Trim(*in.SHA, "0123456789abcdef") != "") {
		return mergeInput{}, 422
	}
	return in, 0
}

type pullPage struct {
	state  string
	before int64
	size   int
}

func parsePullPage(raw string) (pullPage, int) {
	p := pullPage{"open", math.MaxInt64, 30}
	q, err := url.ParseQuery(raw)
	if err != nil {
		return pullPage{}, 422
	}
	for key, values := range q {
		if len(values) != 1 {
			return pullPage{}, 422
		}
		v := values[0]
		switch key {
		case "page":
			if v != "1" {
				return pullPage{}, 422
			}
		case "state":
			if v != "open" && v != "closed" && v != "all" {
				return pullPage{}, 422
			}
			p.state = v
		case "before", "per_page":
			n, err := strconv.ParseInt(v, 10, 64)
			if err != nil || n <= 0 || strconv.FormatInt(n, 10) != v {
				return pullPage{}, 422
			}
			if key == "before" {
				p.before = n
			} else if n <= 100 {
				p.size = int(n)
			} else {
				return pullPage{}, 422
			}
		default:
			return pullPage{}, 422
		}
	}
	return p, 0
}
