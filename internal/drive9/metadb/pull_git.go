package metadb

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/go-git/go-git/v5/plumbing"
	"github.com/ngaut/agent-git-service/internal/gitstore"
)

func (in mergeInput) message(p pull) string {
	title := fmt.Sprintf("Merge pull request #%d from %s", p.Number, p.Head.Ref)
	if in.Title != nil && strings.TrimSpace(*in.Title) != "" {
		title = *in.Title
	}
	body := ""
	if in.Message != nil {
		body = *in.Message
	} else if in.Title == nil {
		body = p.Title
	}
	if body != "" {
		return title + "\n\n" + body
	}
	return title
}

// Only a deleted branch on a detail read may use its creation snapshot.
func (p *pull) refresh(ctx context.Context, repo *gitstore.RepoSession, fallback bool) error {
	for _, ref := range []*pullRef{&p.Head, &p.Base} {
		sha, err := repo.HeadSHA(ctx, ref.Ref)
		if fallback && errors.Is(err, plumbing.ErrReferenceNotFound) {
			continue
		}
		if err != nil {
			return err
		}
		if !commitID(sha) {
			return plumbing.ErrObjectNotFound
		}
		if _, err = repo.FastForward(ctx, plumbing.ZeroHash, plumbing.NewHash(sha)); err != nil {
			return err
		}
		ref.SHA = sha
	}
	return nil
}
