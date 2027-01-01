package native

import "strconv"

// CGI contains only negotiated Smart HTTP parameters. No paths, argv,
// credentials or arbitrary environment entries cross the init boundary.
type CGI struct {
	Discovery, Receive bool
	Length             int64
	Protocol           string
}

func (r CGI) Valid() bool {
	if r.Length < -1 || r.Length == -1 && !r.Receive || r.Discovery != (r.Length == 0) || len(r.Protocol) > 8192 {
		return false
	}
	for i := 0; i < len(r.Protocol); i++ {
		if r.Protocol[i] < 0x20 || r.Protocol[i] >= 0x7f {
			return false
		}
	}
	return true
}

func (r CGI) Environment() []string {
	if !r.Valid() {
		return nil
	}
	method := "POST"
	if r.Discovery {
		method = "GET"
	}
	service := "git-upload-pack"
	if r.Receive {
		service = "git-receive-pack"
	}
	action := service
	query := ""
	if r.Discovery {
		action = "info/refs"
		query = "service=" + service
	}
	env := []string{
		"PATH=/usr/bin:/bin", "HOME=/tmp", "TMPDIR=/tmp", "LC_ALL=C",
		"GIT_CONFIG_NOSYSTEM=1", "GIT_CONFIG_GLOBAL=/dev/null", "GIT_TERMINAL_PROMPT=0",
		"GIT_PROJECT_ROOT=/", "GIT_HTTP_EXPORT_ALL=1", "REMOTE_USER=git",
		"REQUEST_METHOD=" + method, "PATH_INFO=/repo.git/" + action, "QUERY_STRING=" + query,
		"GIT_CONFIG_COUNT=10", "GIT_CONFIG_KEY_0=core.hooksPath", "GIT_CONFIG_VALUE_0=/usr/libexec/ags-hooks",
		"GIT_CONFIG_KEY_1=receive.procReceiveRefs", "GIT_CONFIG_VALUE_1=",
		"GIT_CONFIG_KEY_2=receive.advertisePushOptions", "GIT_CONFIG_VALUE_2=true",
		"GIT_CONFIG_KEY_3=receive.autogc", "GIT_CONFIG_VALUE_3=false",
		"GIT_CONFIG_KEY_4=receive.procReceiveRefs", "GIT_CONFIG_VALUE_4=refs/",
		"GIT_CONFIG_KEY_5=http.receivepack", "GIT_CONFIG_VALUE_5=" + strconv.FormatBool(r.Receive),
		"GIT_CONFIG_KEY_6=http.uploadpack", "GIT_CONFIG_VALUE_6=true",
		"GIT_CONFIG_KEY_7=gc.auto", "GIT_CONFIG_VALUE_7=0",
		"GIT_CONFIG_KEY_8=uploadpack.allowAnySHA1InWant", "GIT_CONFIG_VALUE_8=false",
		"GIT_CONFIG_KEY_9=core.fsmonitor", "GIT_CONFIG_VALUE_9=false",
	}
	if !r.Discovery {
		env = append(env, "CONTENT_TYPE=application/x-"+service+"-request")
		if r.Length >= 0 {
			env = append(env, "CONTENT_LENGTH="+strconv.FormatInt(r.Length, 10))
		}
	}

	if r.Protocol != "" {
		env = append(env, "HTTP_GIT_PROTOCOL="+r.Protocol)
	}
	return env
}
