package metadb

import "testing"

func TestMergeMessage(t *testing.T) {
	title, body, empty := "custom", "message", ""
	p := pull{Number: 42, Head: pullRef{Ref: "feature/test"}, Title: "summary"}
	const def = "Merge pull request #42 from feature/test"
	for _, tc := range []struct {
		title, body *string
		want        string
	}{
		{nil, nil, def + "\n\nsummary"}, {&empty, nil, def}, {nil, &empty, def}, {&title, nil, title}, {nil, &body, def + "\n\nmessage"}, {&title, &body, "custom\n\nmessage"},
	} {
		if got := (mergeInput{Title: tc.title, Message: tc.body}).message(p); got != tc.want {
			t.Fatal(got)
		}
	}
}
